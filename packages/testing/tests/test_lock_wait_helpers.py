"""Checks for the database lock wait helpers used by core and adapter tests."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any, cast

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from packages.core.tests.conftest import wait_for_origin_lock, wait_for_pg_blocker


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
        timer = asyncio.get_running_loop().call_later(
            2.2,  # sleep-ok: must outlast the removed two-second limit
            start.set,
        )
        try:
            await wait_for_origin_lock(sessions, blocker=holder_pid, waiter=blocked_pid)
            assert start.is_set()
            assert not worker.done()
            async with sessions() as observer:
                assert (
                    await observer.scalar(
                        text("SELECT :blocker = ANY(pg_blocking_pids(:waiter))"),
                        {"blocker": holder_pid, "waiter": blocked_pid},
                    )
                    is True
                )
        finally:
            timer.cancel()
            start.set()
            await holder.rollback()
            await worker


async def test_pg_blocker_rejects_a_worker_that_ended_before_waiting(
    db_committing_engine: AsyncEngine,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    loop = asyncio.get_running_loop()
    finished = loop.create_future()
    finished.set_result("done")
    with pytest.raises(AssertionError, match="worker ended without waiting: 'done'"):
        await wait_for_pg_blocker(sessions, blocker=1, work=finished, boundary="finished work")

    cancelled = loop.create_future()
    cancelled.cancel()
    with pytest.raises(AssertionError, match="worker was cancelled"):
        await wait_for_pg_blocker(sessions, blocker=1, work=cancelled, boundary="cancelled work")


async def test_origin_lock_wait_refuses_a_missing_waiter_pid() -> None:
    """Without the pid, the shared helper would accept any backend the blocker holds up."""
    unused = cast(Any, None)
    with pytest.raises(AssertionError, match="the waiting backend's pid is not known yet"):
        await wait_for_origin_lock(unused, blocker=1, waiter=cast(Any, None))
