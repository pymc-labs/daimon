"""Two real transactions meeting on one row lock, in a set order."""

import asyncio
from collections.abc import Awaitable, Callable

from daimon.testing.hang_limit import hang_limit
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..conftest import wait_for_pg_blocker

type Step[R] = Callable[[AsyncSession], Awaitable[R]]


async def backend(session: AsyncSession) -> int:
    pid = await session.scalar(text("SELECT pg_backend_pid()"))
    assert isinstance(pid, int)
    return pid


async def run_behind[R](
    sessions: async_sessionmaker[AsyncSession],
    *,
    hold: Step[object],
    run: Step[R],
    meanwhile: Step[object] | None = None,
) -> R:
    """What `run` returns when it had to wait for the row lock that `hold` took.

    `meanwhile` runs in the holder's transaction once `run` is seen waiting; the holder
    then commits, and `run` goes on in its own transaction.
    """

    async def second() -> R:
        async with sessions.begin() as session:
            return await run(session)

    async with sessions() as holder:
        await hold(holder)
        work = asyncio.create_task(second())
        try:
            await wait_for_pg_blocker(
                sessions, blocker=await backend(holder), work=work, boundary="the row lock wait"
            )
            if meanwhile is not None:
                await meanwhile(holder)
            await holder.commit()
            async with hang_limit("the waiting transaction to finish"):
                return await work
        finally:
            work.cancel()
            await asyncio.gather(work, return_exceptions=True)
