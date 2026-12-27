"""Checks for the database lock wait helpers used by core and adapter tests."""

from __future__ import annotations

import asyncio
import uuid

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from packages.core.tests.conftest import wait_for_origin_lock


async def test_origin_lock_waits_for_a_late_blocked_backend(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    key = uuid.uuid4().int & ((1 << 63) - 1)
    statement = text("SELECT pg_advisory_xact_lock(:key)")
    async with sessions() as holder, sessions() as blocked:
        holder_pid = await holder.scalar(text("SELECT pg_backend_pid()"))
        blocked_pid = await blocked.scalar(text("SELECT pg_backend_pid()"))
        assert isinstance(holder_pid, int) and isinstance(blocked_pid, int)
        await holder.execute(statement, {"key": key})
        start = asyncio.Event()

        async def take_lock() -> None:
            await start.wait()
            await blocked.execute(statement, {"key": key})

        worker = asyncio.create_task(take_lock())
        # The old two-second guard expires before the second backend begins waiting.
        timer = asyncio.get_running_loop().call_later(2.2, start.set)
        try:
            await wait_for_origin_lock(sessions, blocker=holder_pid, waiter=blocked_pid)
        finally:
            timer.cancel()
            start.set()
            await holder.rollback()
            await worker
