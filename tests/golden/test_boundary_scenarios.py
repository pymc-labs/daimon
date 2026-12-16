"""A spend ceiling reached after a turn's HTTP setup closes the turn's stream."""

from __future__ import annotations

import asyncio
import sys
from collections.abc import AsyncIterator
from contextlib import suppress
from datetime import UTC, datetime, timedelta, tzinfo
from typing import Any, cast

import pytest
from anthropic import AsyncAnthropic
from daimon.core.turn import driver as turn_driver
from daimon.core.turn.ceiling import CEILING_MESSAGE
from daimon.core.turn.posture import BillingExempt
from daimon.core.turn.termination import TerminationReason
from daimon.testing.effect_recorder import FakeClock
from daimon.testing.turn_fakes import BlockForever, FakeAnthropic, RecordingLifecycle
from http_turn import EventBytes, HttpTurnFixtures
from turn_scope_plugin import install_turn_scope

NOW = datetime(2026, 10, 9, tzinfo=UTC)


class _Frozen(datetime):
    """The replay's frozen clock, so the mux turn's absolute deadline is NOW's."""

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> datetime:
        return NOW.astimezone(tz) if tz is not None else NOW.replace(tzinfo=None)


# The goldens record the plain card, reactions and in-place answer the chat defaults left.
pytestmark = pytest.mark.usefixtures("plain_cards")


async def test_ceiling_after_http_setup_closes_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    """A virtual deadline expires only after actual SDK setup and first body read.

    The timeout provider cancels and drains the awaited coroutine exactly as
    wait_for does. The production driver owns ceiling classification/delivery.
    No race against SDK import latency or machine wall-clock scheduling exists.
    """
    if "oracle_plugin" not in sys.modules:
        # The replay process installs both through its plugins; a plain run does it here.
        HttpTurnFixtures(monkeypatch)
        install_turn_scope(source=sys.modules[__name__], patch=monkeypatch, clock=_Frozen)
    fake = FakeAnthropic()
    fake.beta.sessions.events.stream_scripts = [[BlockForever()]]
    lifecycle = RecordingLifecycle()
    clock = FakeClock(NOW)
    reading = asyncio.Event()
    original_iteration = EventBytes.__aiter__

    async def read_started(self: EventBytes) -> AsyncIterator[bytes]:
        reading.set()
        async for chunk in original_iteration(self):
            yield chunk

    monkeypatch.setattr(EventBytes, "__aiter__", read_started)
    original_asyncio = cast(Any, turn_driver).asyncio
    timeout_calls: list[float] = []

    class DeadlineClock:
        def __getattr__(self, name: str) -> Any:
            return getattr(original_asyncio, name)

        async def wait_for(self, coroutine: Any, *, timeout: float) -> Any:
            timeout_calls.append(timeout)
            task = asyncio.create_task(coroutine)
            ready = asyncio.create_task(reading.wait())
            try:
                done, _ = await asyncio.wait({task, ready}, return_when=asyncio.FIRST_COMPLETED)
                if task in done:
                    return task.result()
                clock.advance(timeout)
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
                raise TimeoutError
            finally:
                ready.cancel()
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await ready
                with suppress(asyncio.CancelledError):
                    await task

    monkeypatch.setattr(turn_driver, "asyncio", DeadlineClock())
    final = await asyncio.wait_for(
        turn_driver.run_turn(
            anthropic=cast(AsyncAnthropic, fake),
            session_id="sess_ceiling",
            user_message="hi",
            lifecycle=lifecycle,
            cancel=asyncio.Event(),
            billing=BillingExempt(reason="cli-operator-run"),
            now=clock.now,
            deadline=NOW + timedelta(seconds=60),
        ),
        timeout=30,
    )
    assert timeout_calls == [60]
    assert clock.current == NOW + timedelta(seconds=60)
    assert final.error is not None and final.error.kind == "ceiling"
    assert final.error.message == CEILING_MESSAGE
    assert final.termination == TerminationReason.CEILING
    assert len(lifecycle.terminal_failures) == 1
    assert lifecycle.terminal_success == []
    assert fake.beta.sessions.events.stream_calls == 1
    assert fake.beta.sessions.events.streams[0].closed
    assert len(fake.beta.sessions.events.sent_events) == 1
    assert not [
        task
        for task in asyncio.all_tasks()
        if task.get_name() in {"turn.stream_open", "turn.send_initial", "turn.stream_next"}
        and not task.done()
    ]
