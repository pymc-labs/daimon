"""Wait for a live background operation to reach a named boundary."""

from __future__ import annotations

import asyncio


async def wait_parked(
    reached: asyncio.Event,
    owner: asyncio.Task[None],
    boundary: str,
) -> None:
    """Require the boundary while its owner is alive. Never cancel the owner."""

    async def signal() -> None:
        await reached.wait()

    waiter = asyncio.create_task(signal())
    try:
        await asyncio.wait((owner, waiter), return_when=asyncio.FIRST_COMPLETED)
        if owner.done():
            if owner.cancelled():
                raise AssertionError(f"{boundary}: owner was cancelled")
            owner.result()
            raise AssertionError(f"{boundary}: owner ended before interruption")
        await waiter
        if not reached.is_set():
            raise AssertionError(f"{boundary}: signal was withdrawn")
    finally:
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)
