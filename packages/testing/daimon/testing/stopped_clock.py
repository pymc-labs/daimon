"""A stopped event-loop clock: time passes only when the test says.

A test of a timeout or a wait then gives the same answer on a busy machine as on an
idle one, and never sits the wait out.
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import time
from collections.abc import Awaitable, Iterator

import pytest

_HANG_GUARD_S = 10.0
#: The smallest step of the clock, about a microsecond. A power of two, so that sums are exact.
_STEP_S = 2.0**-20


def _in_steps(seconds: float) -> float:
    """`seconds`, rounded up to whole steps. Without it, 4.9 and then 0.1 can end a hair
    before a deadline of 5, and what waits for that deadline waits for good."""
    return math.ceil(seconds / _STEP_S) * _STEP_S


class StoppedClock:
    def __init__(self, now: float) -> None:
        self._now = _in_steps(now)

    def now(self) -> float:
        return self._now

    async def settle(self) -> None:
        """Let the loop run what is ready or due."""
        for _ in range(20):
            await asyncio.sleep(0)

    async def advance(self, seconds: float) -> None:
        """Start what is waiting to start, let `seconds` pass, then fire what is now due."""
        await self.settle()
        self._now += _in_steps(seconds)
        await self.settle()

    async def finish[T](self, work: Awaitable[T]) -> T:
        """`work`'s result without any time passing. Fails, instead of hanging, when it
        waits for time: the guard is real time and is never sat out by a passing test."""
        task = asyncio.ensure_future(work)
        give_up = time.perf_counter() + _HANG_GUARD_S
        while not task.done():
            if time.perf_counter() > give_up:
                task.cancel()
                raise AssertionError("still waiting although no time has passed")
            await asyncio.sleep(0)
        return task.result()


@contextlib.contextmanager
def stopped_clock(*also: str) -> Iterator[StoppedClock]:
    """Stop the running loop's clock, and each `also` monotonic reading with it
    (a dotted name such as ``"time.monotonic"``)."""
    loop = asyncio.get_running_loop()
    clock = StoppedClock(loop.time())
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(loop, "time", clock.now)
        for name in also:
            patch.setattr(name, clock.now)
        yield clock
