"""A staged switch's scheduler loop runs on its own loop, one pass per workspace whose switch
is On; Off, Report only and a retired workspace run nothing."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any, cast
from unittest.mock import AsyncMock

from daimon.adapters.scheduler import staged
from daimon.adapters.scheduler.main import (
    _run_loops,  # pyright: ignore[reportPrivateUsage]  # loop-level test
)
from daimon.core._models import FeatureValue, Tenant
from daimon.core.config import Settings
from daimon.testing.factories import make_tenant
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def test_a_pass_runs_only_where_the_switch_is_on(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenants: dict[str, uuid.UUID] = {}
    for value in ("off", "shadow", "on", "retired"):
        tenants[value] = (await make_tenant(db_session, workspace_id=value)).id
        if value != "off":
            db_session.add(
                FeatureValue(
                    tenant_id=tenants[value],
                    tier="workspace",
                    key="github_user_access",
                    value="shadow" if value == "shadow" else "on",
                    surface="cli",
                )
            )
    await db_session.execute(
        update(Tenant).where(Tenant.id == tenants["retired"]).values(retired_at=datetime.now(UTC))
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
    assert [loop.switch for loop in staged.LOOPS] == ["github_user_access"]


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
