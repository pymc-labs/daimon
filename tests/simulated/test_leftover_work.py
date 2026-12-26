"""The world's end-of-test check: a session close that ends by itself is not a leak."""

from __future__ import annotations

import asyncio
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from .world import _end_leftover_work  # pyright: ignore[reportPrivateUsage]


class _SlowClose(AsyncSession):
    """A session whose close takes a moment, as a connection close does on a busy machine."""

    def __init__(self, closing_s: float) -> None:
        super().__init__()
        self.closing_s = closing_s
        self.closed = False

    async def close(self) -> None:
        await asyncio.sleep(self.closing_s)
        self.closed = True


async def _cancelled_inside_the_close(session: _SlowClose) -> None:
    """A task cancelled twice: once to leave its work, once while its session closes."""

    async def work() -> None:
        async with session:
            await asyncio.sleep(60)

    task = asyncio.create_task(work())
    await asyncio.sleep(0)
    task.cancel()
    await asyncio.sleep(0.01)  # `__aexit__` has started the close
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def test_a_session_close_a_cancelled_task_left_behind_is_let_finish_and_not_reported() -> (
    None
):
    before = asyncio.all_tasks()
    session = _SlowClose(0.2)
    await _cancelled_inside_the_close(session)
    assert not session.closed, "the close is still going when the check starts"
    assert await _end_leftover_work(before) == []
    assert session.closed, "it ended by itself, not by being cancelled"


async def test_a_session_close_that_does_not_end_is_still_reported() -> None:
    before = asyncio.all_tasks()
    session = _SlowClose(60)
    await _cancelled_inside_the_close(session)
    left = await _end_leftover_work(before, closing_s=0.05)
    assert len(left) == 1 and "close" in left[0], left
    assert not session.closed


async def test_a_task_that_is_not_a_session_close_is_still_reported() -> None:
    before = asyncio.all_tasks()
    forgotten: Any = asyncio.create_task(asyncio.sleep(60), name="forgotten")
    left = await _end_leftover_work(before)
    assert len(left) == 1 and left[0].startswith("forgotten"), left
    assert forgotten.cancelled()


async def test_a_real_leftover_is_reported_even_while_a_session_close_is_going() -> None:
    before = asyncio.all_tasks()
    ran_on: list[str] = []

    async def leak() -> None:
        await asyncio.sleep(0.05)
        ran_on.append("after the close was waited for")

    session = _SlowClose(0.2)
    await _cancelled_inside_the_close(session)
    leaked = asyncio.create_task(leak(), name="real-leak")
    left = await _end_leftover_work(before)
    assert [name.split()[0] for name in left] == ["real-leak"], left
    assert leaked.cancelled() and not ran_on, "it was cancelled at once, not let finish"
