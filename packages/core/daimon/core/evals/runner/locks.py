"""Postgres advisory locks that make workers take turns on a shared resource: the shared eval
environment, or a live target whose reset hook serializes its items."""

from __future__ import annotations

import asyncio
import contextlib

from daimon.core.evals.sandbox.runtime import SandboxError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine


async def environment_lock(
    engine: AsyncEngine, environment_id: str, cancel: asyncio.Event, poll_s: float = 5.0
) -> AsyncConnection:
    """A connection holding the Postgres lock on a shared environment, once no other worker
    holds it; SandboxError when `cancel` is set first. `release_environment` frees it."""
    key = f"eval-environment:{environment_id}"
    while True:
        conn = await engine.connect()
        try:
            held = await conn.scalar(text("select pg_try_advisory_lock(hashtextextended(:k, 0))"),
                                     {"k": key})  # fmt: skip
            await conn.commit()
        except BaseException:
            await conn.close()
            raise
        if held:
            return conn
        await conn.close()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(cancel.wait(), poll_s)
        if cancel.is_set():
            raise SandboxError("the shared eval environment stayed busy")


async def release_environment(conn: AsyncConnection) -> None:
    try:
        await conn.execute(text("select pg_advisory_unlock_all()"))
        await conn.commit()
    except Exception:
        # A dropped connection frees its locks.
        await conn.invalidate()
    finally:
        await conn.close()
