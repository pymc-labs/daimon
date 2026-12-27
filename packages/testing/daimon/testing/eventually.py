"""Wait for work in the background without guessing how long it takes."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

from daimon.testing.hang_limit import HANG_LIMIT_S


async def eventually(
    check: Callable[[], Awaitable[bool]], *, seconds: float = HANG_LIMIT_S
) -> bool:
    """True as soon as `check` holds; False after `seconds`, which only a failure waits out."""
    try:
        async with asyncio.timeout(seconds):
            while not await check():
                await asyncio.sleep(0.01)
    except TimeoutError:
        return False
    return True
