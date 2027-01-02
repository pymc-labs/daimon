"""Database engines that never finish closing, as behind a network that went silent."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Sequence
from typing import Final

import pytest
from daimon.core import process_owner
from sqlalchemy.ext.asyncio import AsyncEngine

GIVEN_UP_AFTER_S: Final = 5.0


async def ends_without_its_engines[T](
    process: Awaitable[T], *, engines: int, limits: Sequence[float]
) -> T:
    """Run a process to its end, which has to come by itself though closing an engine never
    returns. It must ask as many `engines` to close, and `limits` hold its `HardExit`'s by
    then. What the process returns or raises passes through.

    One that waits for an engine is let go after 5 seconds, so that it fails and hangs nobody.
    """
    asked: list[bool] = []
    let_go = asyncio.Event()

    async def dispose(engine: AsyncEngine, close: bool = True) -> None:
        asked.append(len(limits) > 0)
        await let_go.wait()

    timer = asyncio.get_running_loop().call_later(GIVEN_UP_AFTER_S, let_go.set)
    try:
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(AsyncEngine, "dispose", dispose)
            patch.setattr(process_owner, "ENGINE_CLOSE_S", 0.01)
            return await process
    finally:
        timer.cancel()
        assert not let_go.is_set(), "the process waited for an engine that never closed"
        assert asked == [True] * engines, "engines asked to close, with the last resort set"
