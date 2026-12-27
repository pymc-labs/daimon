"""One limit for waits that only a failing test would exhaust."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Final

HANG_LIMIT_S: Final = 60.0


@asynccontextmanager
async def hang_limit(wait: str) -> AsyncIterator[None]:
    """Fail after 60 seconds when the named wait does not finish."""
    guard = asyncio.timeout(HANG_LIMIT_S)
    try:
        async with guard:
            yield
    except TimeoutError as expired:
        if not guard.expired():
            raise
        raise AssertionError(
            f"Timed out after {HANG_LIMIT_S:g} seconds waiting for {wait}"
        ) from expired
