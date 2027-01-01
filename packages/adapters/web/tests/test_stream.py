"""A turn stream replays what a reader missed and ends each segment at `done`."""

from __future__ import annotations

import ast
import asyncio
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.adapters.web import stream as stream_module
from daimon.adapters.web.caller import WebCaller, viewer_of
from daimon.adapters.web.runtime import WebRuntime
from daimon.adapters.web.stream import (
    KEEP_CLOSED_S,
    OTHER_TURN,
    Event,
    StreamRegistry,
    StreamViewer,
    TurnStream,
    sse_response,
)
from daimon.testing.hang_limit import hang_limit
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .chat_support import funded_workspace, person_becomes, sse_frames, visitor_of


async def _read(stream: TurnStream, after: int) -> list[tuple[int, Event]]:
    return [item async for item in stream.segment(after)]


async def test_a_reader_resumes_after_the_last_event_it_saw() -> None:
    stream = TurnStream(uuid.uuid4())
    for text in ("a", "b", "c"):
        await stream.publish({"type": "delta", "text": text})
    await stream.publish({"type": "done", "message": {}})

    resumed = await _read(stream, 2)

    assert [i for i, _ in resumed] == [3, 4], "Last-Event-ID 2 gets 3 and the done"


async def test_a_segment_ends_at_done_and_the_next_starts_after_it() -> None:
    stream = TurnStream(uuid.uuid4())
    await stream.publish({"type": "card", "card": {}})
    await stream.publish({"type": "done", "message": {}})
    reader = asyncio.create_task(_read(stream, stream.last_id))
    await stream.publish({"type": "delta", "text": "more"})
    await stream.publish({"type": "done", "message": {}})

    assert [e["type"] for _, e in await _read(stream, 0)] == ["card", "done"]
    assert [e["type"] for _, e in await reader] == ["delta", "done"], "a live reader waits"


async def test_closing_ends_a_waiting_reader() -> None:
    stream = TurnStream(uuid.uuid4())
    reader = asyncio.create_task(_read(stream, 0))
    await stream.close()
    assert await reader == []


async def test_a_reader_too_far_behind_gets_a_snapshot_or_the_done() -> None:
    stream = TurnStream(uuid.uuid4())
    stream.snapshot = lambda: [{"type": "text", "text": "all so far"}]
    for _ in range(5000):
        await stream.publish({"type": "delta", "text": "x"})
    reader = asyncio.create_task(_read(stream, 1))
    await asyncio.sleep(0)
    await stream.publish({"type": "done", "message": {}})

    assert [e["type"] for _, e in await reader] == ["text", "done"]
    assert [e["type"] for _, e in await _read(stream, 1)] == ["done"], "done holds it all"


def test_one_running_turn_per_thread_and_finished_ones_expire() -> None:
    now = [0.0]
    registry = StreamRegistry(clock=lambda: now[0])
    thread = uuid.uuid4()
    stream = registry.open(thread, uuid.uuid4())
    try:
        registry.open(thread, uuid.uuid4())
        raise AssertionError("a second turn must not start")
    except RuntimeError:
        pass
    stream.closed_at = 0.0
    assert registry.running(thread) is None and registry.get(thread) is stream
    now[0] = KEEP_CLOSED_S + 1
    assert registry.get(thread) is None, "dropped a while after it finished"


async def test_event_ids_name_their_turn_and_another_turns_id_is_not_a_position() -> None:
    first, second = TurnStream(uuid.uuid4()), TurnStream(uuid.uuid4())
    for _ in range(3):
        await first.publish({"type": "delta", "text": "a"})

    assert first.epoch != second.epoch, "each turn has an epoch of its own"
    assert first.position(first.event_id(2)) == 2, "its own id reads back as a position"
    assert first.position(None) == 0, "no id starts from the beginning"
    assert first.position(second.event_id(2)) == OTHER_TURN, "another turn's id is no position"
    assert first.position("3") == OTHER_TURN, "an id without an epoch is no position"


async def test_a_reader_with_another_turns_id_gets_the_reply_so_far() -> None:
    stream = TurnStream(uuid.uuid4())
    stream.snapshot = lambda: [{"type": "text", "text": "so far"}]
    await stream.publish({"type": "delta", "text": "x"})
    reader = asyncio.create_task(_read(stream, OTHER_TURN))
    await asyncio.sleep(0)
    await stream.publish({"type": "done", "message": {}})

    assert [e["type"] for _, e in await reader] == ["text", "done"], "a snapshot, then live"


async def test_a_closed_stream_is_dropped_though_nobody_asks_for_it(monkeypatch: Any) -> None:
    monkeypatch.setattr(stream_module, "KEEP_CLOSED_S", 0.01)
    registry = StreamRegistry()
    thread = uuid.uuid4()
    stream = registry.open(thread, uuid.uuid4())
    stream.snapshot = lambda: [{"type": "text", "text": "big"}]
    await stream.close()
    registry.close_later(thread, stream)
    await asyncio.sleep(0.05)

    assert registry._streams.get(thread) is None, "dropped without a later get"  # pyright: ignore[reportPrivateUsage]
    assert stream.snapshot() == [], "the turn's state is released when the stream closes"


async def test_a_newer_turn_is_not_dropped_by_an_older_ones_timer(monkeypatch: Any) -> None:
    monkeypatch.setattr(stream_module, "KEEP_CLOSED_S", 0.01)
    registry = StreamRegistry()
    thread = uuid.uuid4()
    old = registry.open(thread, uuid.uuid4())
    await old.close()
    old.closed_at = 0.0
    registry.close_later(thread, old)
    newer = registry.open(thread, uuid.uuid4())
    await asyncio.sleep(0.05)

    assert registry.get(thread) is newer, "the timer drops only the stream it was set for"


async def _shown(stream: TurnStream, viewer: StreamViewer) -> list[str]:
    """What a browser gets: each event's type, and `ping`."""
    async with hang_limit("the stream to end"):
        body = [str(part) async for part in sse_response(stream, viewer).body_iterator]
    return ["ping" if part.startswith(":") else sse_frames(part)[0][1]["type"] for part in body]


async def _answered(deltas: int = 1) -> TurnStream:
    stream = TurnStream(uuid.uuid4())
    for _ in range(deltas):
        await stream.publish({"type": "delta", "text": "x"})
    await stream.publish({"type": "done", "message": {"content": "x"}})
    return stream


@pytest.mark.parametrize(
    ("change", "shown"),
    [
        ("none", ["delta", "done"]),
        ("owner_suspended", ["delta", "done"]),
        ("viewer_suspended", []),
    ],
)
async def test_a_stream_asks_about_its_viewer_and_not_about_the_owner_of_the_turn(
    db_session_factory: async_sessionmaker[AsyncSession], change: str, shown: list[str]
) -> None:
    ws = await funded_workspace(db_session_factory)
    guest = await visitor_of(db_session_factory, ws)
    viewer, owner = (ws.person, guest)
    runtime = cast(WebRuntime, SimpleNamespace(sessionmaker=db_session_factory))
    reader = viewer_of(runtime, cast(WebCaller, SimpleNamespace(person=viewer)))
    who, _, what = change.partition("_")
    if what:
        await person_becomes(db_session_factory, viewer if who == "viewer" else owner, what)
    assert await _shown(await _answered(), reader) == shown


async def test_no_event_is_sent_on_an_answer_older_than_the_interval() -> None:
    now, asked = [100.0], list[float]()

    async def here() -> bool:
        asked.append(now[0])
        return True

    stream = TurnStream(uuid.uuid4())
    parts = sse_response(stream, StreamViewer(here, clock=lambda: now[0])).body_iterator
    for kind, at in [("delta", 100.0), ("delta", 114.9), ("delta", 115.0), ("done", 115.1)]:
        now[0] = at
        await stream.publish({"type": kind})
        await anext(aiter(parts))
    assert asked == [100.0, 115.0, 115.1], "the first event, one too late, and the final one"


async def test_a_viewer_who_is_gone_gets_no_text_and_no_ping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def gone() -> bool:
        return False

    assert await _shown(await _answered(), StreamViewer(gone)) == [], "the first event asks"
    with monkeypatch.context() as quick:
        quick.setattr(stream_module, "PING_S", 0.01)
        quiet = await _shown(TurnStream(uuid.uuid4()), StreamViewer(gone))
    assert quiet == []


async def test_a_stream_is_held_while_its_viewer_cannot_be_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Nothing but pings until the question is answered, then everything that was held."""
    answers = iter([False, True, False, True])  # before the first event, and the final one

    async def ask() -> bool:
        if not next(answers):
            raise OSError("no database")
        return True

    with monkeypatch.context() as quick:
        quick.setattr(stream_module, "VIEWER_RETRY_S", 0.03)
        quick.setattr(stream_module, "PING_S", 0.01)
        shown = await _shown(await _answered(2), StreamViewer(ask))
    assert [s for s in shown if s != "ping"] == ["delta", "delta", "done"]
    first, last = shown.index("delta"), shown.index("done")
    assert shown[:first] and set(shown[:first]) == {"ping"}, "pings go on while it is held"
    assert shown[first:last] == ["delta", "delta", *["ping"] * (last - first - 2)]
    assert last - first > 2, "the final reply was held too"


async def test_a_question_that_takes_too_long_is_asked_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its late yes could be older than any text may be sent on."""
    asked: list[int] = []

    async def hangs_then_no() -> bool:
        asked.append(1)
        if len(asked) == 1:
            await asyncio.Event().wait()
        return False

    with monkeypatch.context() as quick:
        quick.setattr(stream_module, "VIEWER_ANSWER_S", 0.01, raising=False)
        quick.setattr(stream_module, "VIEWER_RETRY_S", 0.01)
        shown = await _shown(await _answered(), StreamViewer(hangs_then_no))
    assert (shown, len(asked)) == ([], 2)


async def test_what_comes_while_a_snapshot_is_held_follows_it() -> None:
    stream = TurnStream(uuid.uuid4())
    stream.snapshot = lambda: [{"type": "text", "text": "so far"}, {"type": "step"}]
    await stream.publish({"type": "delta", "text": "x"})
    events = stream.segment(OTHER_TURN)
    shown = [(await anext(events))[1]["type"]]
    await stream.publish({"type": "card"})
    await stream.publish({"type": "done", "message": {}})
    async with hang_limit("the rest of the reply"):
        shown += [event["type"] async for _, event in events]
    assert shown == ["text", "step", "card", "done"]


async def test_a_reader_held_past_the_buffer_gets_a_snapshot_and_no_gap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(stream_module, "KEEP_EVENTS", 3)
    stream = TurnStream(uuid.uuid4())
    said: list[str] = []
    stream.snapshot = lambda: [{"type": "text", "text": "".join(said)}]

    async def say(*words: str) -> None:
        for word in words:
            said.append(word)
            await stream.publish({"type": "delta", "text": word})

    await say("a")
    events = stream.segment(0)
    shown = [(await anext(events))[1]]
    await say("b", "c", "d", "e", "f")
    async with hang_limit("the reply as it stands"):
        shown.append((await anext(events))[1])
    await say("g")
    await stream.publish({"type": "done", "message": {}})
    async with hang_limit("the rest of the reply"):
        shown += [event async for _, event in events]
    assert [e.get("text", e["type"]) for e in shown] == ["a", "abcdef", "g", "done"]


#: Every streamed response of the web app, and whether it asks about its viewer again.
_STREAMS = {
    ("stream.py", "sse_response"): "asks",
    ("workflows.py", "stream"): "asks",
    # Downloads of a bundle built when they start: they end by themselves and wait for nothing.
    ("evals.py", "run_blind_export"): "ends by itself",
    ("evals.py", "export_bundle"): "ends by itself",
}


def test_every_streamed_response_is_listed_with_whether_it_asks_about_its_viewer() -> None:
    found: dict[tuple[str, str], str] = {}
    for path in Path(stream_module.__file__).parent.glob("**/*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            own = [n for stmt in node.body for n in _own_nodes(stmt)]
            names = {
                n.func.id for n in own if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
            }
            if names & {"StreamingResponse", "EventSourceResponse"}:
                asks = "viewer" in {n.id for n in own if isinstance(n, ast.Name)} or (
                    "viewer_of" in names
                )
                found[path.name, node.name] = "asks" if asks else "ends by itself"
    assert found == _STREAMS


def _own_nodes(stmt: ast.AST) -> list[ast.AST]:
    """The nodes of `stmt`, without those of a function defined in it."""
    if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return []
    return [stmt, *(n for child in ast.iter_child_nodes(stmt) for n in _own_nodes(child))]
