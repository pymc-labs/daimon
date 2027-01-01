"""A running turn's events, kept so a browser can re-attach after the last one it saw.

Whoever opened a stream is asked about again while it is open (`StreamViewer`).

An event's id is `<turn>:<n>`: the turn's own epoch and its position. A browser that
comes back with another turn's id (a new turn, a restart) is sent a snapshot.
"""

from __future__ import annotations

import asyncio
import functools
import json
import math
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import structlog
from fastapi.responses import StreamingResponse

log = structlog.get_logger(__name__)

Event = dict[str, Any]

#: Events kept per turn; a browser further behind gets a snapshot instead.
KEEP_EVENTS = 4096
#: How long a finished turn's events stay readable.
KEEP_CLOSED_S = 300.0
#: A comment line this often keeps proxies from closing an idle stream.
PING_S = 15.0
PING = ": ping\n\n"
#: How long an answer that the reader of an open stream is still here holds.
VIEWER_ASKED_S = 15.0
#: How long that question may take; a slower one has failed.
VIEWER_ANSWER_S = 5.0
#: How long an open stream waits before it asks again after a question that failed.
VIEWER_RETRY_S = 2.0


#: `TurnStream.position` of an id that is not from this turn.
OTHER_TURN = -1


class TurnStream:
    """One turn's events with increasing ids. A `done` event ends a segment: the reply
    so far is saved, and the turn either ended or waits on a card."""

    def __init__(self, message_id: uuid.UUID) -> None:
        self.message_id = message_id  # the user message that started the turn
        self.epoch = uuid.uuid4().hex[:12]
        self.closed_at: float | None = None
        self.waiting = False  # a card is open: nothing more until it is answered
        self.reply_id: uuid.UUID | None = None  # the reply the live events build
        self.writer: str | None = None  # the agent the turn was admitted for
        # The live reply as events, for a reader whose `after` was dropped.
        self.snapshot: Callable[[], list[Event]] = list
        self._events: deque[tuple[int, Event]] = deque(maxlen=KEEP_EVENTS)
        self._last = 0
        self._changed = asyncio.Condition()

    @property
    def last_id(self) -> int:
        return self._last

    def event_id(self, position: int) -> str:
        return f"{self.epoch}:{position}"

    def position(self, event_id: str | None) -> int:
        """Where a browser that last saw `event_id` stands: 0 with none, `OTHER_TURN` for
        an id this turn did not issue."""
        if not event_id:
            return 0
        epoch, _, seen = event_id.partition(":")
        return int(seen) if epoch == self.epoch and seen.isdigit() else OTHER_TURN

    @property
    def closed(self) -> bool:
        return self.closed_at is not None

    async def publish(self, event: Event) -> int:
        async with self._changed:
            self._last += 1
            self._events.append((self._last, event))
            self._changed.notify_all()
            return self._last

    async def close(self) -> None:
        async with self._changed:
            self.closed_at = time.monotonic()
            # The saved reply and the buffered `done` serve a late reader; the turn's
            # state the snapshot reads is no longer needed.
            self.snapshot = list
            self._changed.notify_all()

    def _has_news(self, after: int) -> bool:
        return self._last > after or self.closed

    async def segment(self, after: int) -> AsyncIterator[tuple[int, Event]]:
        """Events after `after` up to and including the next `done`, or until closed."""
        while True:
            async with self._changed:
                await self._changed.wait_for(functools.partial(self._has_news, after))
                closed = self.closed
            if self._events and after < self._events[0][0] - 1:
                # Dropped from the buffer, at the start or while the reader was slow: a
                # buffered `done` holds the whole reply; otherwise the reply as it stands,
                # then live events.
                done = next(((i, e) for i, e in self._events if e["type"] == "done"), None)
                if done is not None:
                    yield done
                    return
                # Together, before anything is yielded: events go on while a reader is away.
                after, reply = self._last, self.snapshot()
                for event in reply:
                    yield after, event
                continue
            after = max(after, 0)
            fresh = [(i, e) for i, e in self._events if i > after]
            for event_id, event in fresh:
                yield event_id, event
                if event["type"] == "done":
                    return
                after = event_id
            if closed and not fresh:
                return


class StreamRegistry:
    """The turn stream of each web thread; a finished one is dropped after a while."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._streams: dict[uuid.UUID, TurnStream] = {}
        self._clock = clock

    def get(self, thread_id: uuid.UUID) -> TurnStream | None:
        stream = self._streams.get(thread_id)
        closed_at = stream.closed_at if stream is not None else None
        if closed_at is not None and self._clock() - closed_at > KEEP_CLOSED_S:
            del self._streams[thread_id]
            return None
        return stream

    def running(self, thread_id: uuid.UUID) -> TurnStream | None:
        stream = self.get(thread_id)
        return stream if stream is not None and not stream.closed else None

    def open(self, thread_id: uuid.UUID, message_id: uuid.UUID) -> TurnStream:
        if self.running(thread_id) is not None:
            raise RuntimeError("a turn is already running in this thread")
        stream = self._streams[thread_id] = TurnStream(message_id)
        return stream

    def close_later(self, thread_id: uuid.UUID, stream: TurnStream) -> None:
        """Drop a closed `stream` after `KEEP_CLOSED_S`, though nobody asks for it."""

        def drop() -> None:
            if self._streams.get(thread_id) is stream:
                del self._streams[thread_id]

        asyncio.get_running_loop().call_later(KEEP_CLOSED_S, drop)


def _frame(event_id: str, event: Event) -> str:
    return f"id: {event_id}\ndata: {json.dumps(event, separators=(',', ':'))}\n\n"


class StreamViewer:
    """The person who opened a stream, which need not be the one whose work it shows.

    Nothing is sent on an answer older than `VIEWER_ASKED_S`, and the final event always asks.
    Only a clear no ends a stream: a browser takes a stream that ends for a finished answer, so
    one whose question cannot be answered is held, and asks again."""

    def __init__(
        self, ask: Callable[[], Awaitable[bool]], clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._ask = ask
        self._clock = clock
        self._here_at = -math.inf
        self.gone = False

    async def asked(self, *, final: bool = False) -> AsyncIterator[str]:
        """Pings to send until it is known whether the reader is still here, then `gone` says."""
        if not final and self._clock() - self._here_at < VIEWER_ASKED_S:
            return
        answer = asyncio.ensure_future(self._answer())
        try:
            while not (await asyncio.wait({answer}, timeout=PING_S))[0]:
                yield PING
            self.gone = not answer.result()
        finally:
            answer.cancel()

    async def _answer(self) -> bool:
        while True:
            asked_at = self._clock()
            try:
                async with asyncio.timeout(VIEWER_ANSWER_S):
                    here = await self._ask()
            except Exception as error:  # named boundary: whatever the read raised, ask again
                log.warning("web.stream.viewer_unread", error=type(error).__name__)
                await asyncio.sleep(VIEWER_RETRY_S)
                continue
            self._here_at = asked_at
            return here


async def _with_pings(stream: TurnStream, viewer: StreamViewer, after: int) -> AsyncIterator[str]:
    events = stream.segment(after)
    pending = asyncio.ensure_future(anext(events))
    try:
        while True:
            done, _ = await asyncio.wait({pending}, timeout=PING_S)
            if done:
                try:
                    event_id, event = pending.result()
                except StopAsyncIteration:
                    return
                part, final = _frame(stream.event_id(event_id), event), event["type"] == "done"
            else:
                part, final = PING, False
            async for ping in viewer.asked(final=final):
                yield ping
            if viewer.gone:
                return
            yield part
            if done:
                pending = asyncio.ensure_future(anext(events))
    finally:
        pending.cancel()


def sse_response(stream: TurnStream, viewer: StreamViewer, after: int = 0) -> StreamingResponse:
    """The stream's events after position `after`, up to the next `done`, while `viewer` is
    still here."""
    return StreamingResponse(
        _with_pings(stream, viewer, after),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )
