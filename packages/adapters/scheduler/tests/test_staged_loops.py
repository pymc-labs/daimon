"""A staged switch's scheduler loop runs on its own loop, one pass per workspace whose switch
is On; Off, Report only and a retired workspace run nothing."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from typing import Any, cast
from unittest.mock import AsyncMock

from daimon.adapters.scheduler import staged
from daimon.adapters.scheduler.main import (
    _run_loops,  # pyright: ignore[reportPrivateUsage]  # loop-level test
)
from daimon.core.config import Settings
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import make_tenant
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def _set(session: AsyncSession, tenant: uuid.UUID, key: str, value: str) -> None:
    """A server admin's workspace value; "retired" is On for a workspace then retired."""
    await set_feature_value(
        session,
        tenant_id=tenant,
        target=FeatureTarget("workspace"),
        key=key,
        value="on" if value == "retired" else value,
        set_by=None,
        surface="cli",
    )


async def test_a_pass_runs_only_where_the_switch_is_on(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenants: dict[str, uuid.UUID] = {}
    for value in ("off", "shadow", "on", "retired"):
        tenants[value] = (await make_tenant(db_session, workspace_id=value)).id
        if value != "off":
            await _set(db_session, tenants[value], "github_user_access", value)
    await db_session.execute(
        text("UPDATE tenants SET retired_at = now() WHERE id = :t"), {"t": tenants["retired"]}
    )
    await db_session.commit()
    seen: list[uuid.UUID] = []

    async def step(session: AsyncSession, settings: Settings, tenant_id: uuid.UUID) -> None:
        assert session.in_transaction()
        seen.append(tenant_id)

    loop = staged.StagedLoop("github_user_access", "test", step)
    settings = cast(Settings, object())  # handed through to the step untouched
    await staged.run_staged_loop(loop, db_session_factory, settings)
    assert seen == [tenants["on"]]


def test_a_switch_whose_step_is_not_built_registers_no_loop() -> None:
    """No loop, no task: `main` starts one per registered loop, and none is built yet."""
    assert staged.LOOPS == ()
    assert staged.registered([("github_user_access", "refresh", None)]) == ()

    async def step(session: AsyncSession, settings: Settings, tenant_id: uuid.UUID) -> None: ...

    [loop] = staged.registered([("github_user_access", "refresh", step)])
    assert (loop.switch, loop.step) == ("github_user_access", step)


async def test_a_tick_while_the_switch_is_off_everywhere_is_one_read(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    for value in ("off", "shadow"):
        tenant = (await make_tenant(db_session, workspace_id=value)).id
        await _set(db_session, tenant, "history_search", value)
    await db_session.commit()
    statements: list[str] = []

    def count(conn: object, cursor: object, statement: str, *_: object) -> None:
        statements.append(statement)

    async def step(session: AsyncSession, settings: Settings, tenant_id: uuid.UUID) -> None:
        raise AssertionError("ran while Off")

    connection = (await db_session.connection()).sync_connection
    assert connection is not None
    event.listen(connection, "before_cursor_execute", count)
    try:
        loop = staged.StagedLoop("history_search", "test", step)
        await staged.run_staged_loop(loop, db_session_factory, cast(Settings, object()))
    finally:
        event.remove(connection, "before_cursor_execute", count)
    assert len(statements) == 1, statements


async def test_each_staged_loop_runs_beside_dispatch_until_stopped() -> None:
    stop = asyncio.Event()
    passes = 0

    async def staged_pass() -> None:
        nonlocal passes
        passes += 1
        if passes == 2:
            stop.set()

    noop: Callable[[], Awaitable[None]] = AsyncMock()
    kwargs: dict[str, Any] = {"usage_sweep": None, "interval_s": 0.01, "stop_event": stop}
    async with asyncio.timeout(5):
        await _run_loops(
            tick=noop,
            housekeeping=noop,
            github_sessions=noop,
            privacy_sweep=noop,
            compute_sweep=noop,
            compute_task_poll=noop,
            staged_loops=[staged_pass],
            **kwargs,
        )
    assert passes == 2
