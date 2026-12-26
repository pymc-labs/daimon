"""The world's end-of-test check: a SQLAlchemy exit that ends by itself is not a leak."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from .world import _end_leftover_work  # pyright: ignore[reportPrivateUsage]


@dataclass
class _HeldExit:
    """A session exit whose caller has been cancelled while the driver ends its transaction."""

    release: asyncio.Event
    failure: list[BaseException]


@asynccontextmanager
async def _exit_left_behind(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, context: str
) -> AsyncIterator[_HeldExit]:
    """`context` is `session` (`async with session`) or `sessionmaker.begin`: the driver's
    transaction end is held, and the task inside the context is cancelled meanwhile, so
    SQLAlchemy's shielded exit goes on without it."""
    release, entered = asyncio.Event(), asyncio.Event()
    held = _HeldExit(release, [])
    command = "COMMIT;" if context == "sessionmaker.begin" else "ROLLBACK;"
    execute = asyncpg.Connection.execute  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    ready = False

    async def hold(connection: asyncpg.Connection, query: str, *args: Any, **kwargs: Any) -> Any:
        if ready and query == command and not entered.is_set():
            entered.set()
            await release.wait()
            if held.failure:
                raise held.failure[0]
        return await execute(connection, query, *args, **kwargs)

    sessions = async_sessionmaker(engine)

    async def owner() -> None:
        nonlocal ready
        manager = sessions.begin() if context == "sessionmaker.begin" else sessions()
        async with manager as db:
            await db.execute(text("SELECT 1"))
            ready = True

    with monkeypatch.context() as patch:
        patch.setattr(asyncpg.Connection, "execute", hold)
        task = asyncio.create_task(owner())
        await asyncio.wait_for(entered.wait(), 5)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        try:
            yield held
        finally:
            release.set()
            await asyncio.sleep(0)


@pytest.mark.parametrize("context", ["session", "sessionmaker.begin"])
async def test_a_session_exit_a_cancelled_task_left_behind_is_let_finish_and_not_reported(
    db_nullpool_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, context: str
) -> None:
    before = asyncio.all_tasks()
    async with _exit_left_behind(db_nullpool_engine, monkeypatch, context) as held:
        asyncio.get_running_loop().call_soon(held.release.set)  # it ends while the check waits
        assert await _end_leftover_work(before) == []


@pytest.mark.parametrize("context", ["session", "sessionmaker.begin"])
async def test_a_session_exit_that_does_not_end_is_still_reported(
    db_nullpool_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, context: str
) -> None:
    before = asyncio.all_tasks()
    async with _exit_left_behind(db_nullpool_engine, monkeypatch, context):
        left = await _end_leftover_work(before, closing_s=0.05)
        assert len(left) == 1, left


@pytest.mark.parametrize("context", ["session", "sessionmaker.begin"])
async def test_a_session_exit_that_ends_with_an_error_is_reported(
    db_nullpool_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, context: str
) -> None:
    before = asyncio.all_tasks()
    async with _exit_left_behind(db_nullpool_engine, monkeypatch, context) as held:
        held.failure.append(ConnectionResetError("the connection dropped"))
        asyncio.get_running_loop().call_soon(held.release.set)
        left = await _end_leftover_work(before)
        assert len(left) == 1 and "ConnectionResetError" in left[0], left


async def test_a_task_that_is_not_a_session_exit_is_still_reported() -> None:
    before = asyncio.all_tasks()
    forgotten = asyncio.create_task(asyncio.Event().wait(), name="forgotten")
    left = await _end_leftover_work(before)
    assert len(left) == 1 and left[0].startswith("forgotten"), left
    assert forgotten.cancelled()


@pytest.mark.parametrize("context", ["session", "sessionmaker.begin"])
async def test_a_real_leftover_is_reported_and_cancelled_at_once_while_an_exit_is_going(
    db_nullpool_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, context: str
) -> None:
    """The exit ends only once the leak is cancelled, so waiting for the exit first would fail."""
    before = asyncio.all_tasks()
    async with _exit_left_behind(db_nullpool_engine, monkeypatch, context) as held:

        async def leak() -> None:
            try:
                await asyncio.Event().wait()
            finally:
                held.release.set()

        leaked = asyncio.create_task(leak(), name="real-leak")
        left = await _end_leftover_work(before, closing_s=0.05)
        assert [name.split()[0] for name in left] == ["real-leak"], left
        assert leaked.cancelled()
