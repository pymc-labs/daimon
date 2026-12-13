"""The scheduler loops of the staged switches, each a pass per workspace where it is On.

A staged switch's build adds its loop to `LOOPS` from its own module's step; `main` runs
each on its own loop, so a new one needs no change there. A pass reads the workspaces, then
gives each one whose switch is On (`switch_on`) its own transaction; Report only and Off
run nothing.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Final

from daimon.adapters.scheduler.boundary import scheduler_step
from daimon.core import github_user_access
from daimon.core._models import Tenant
from daimon.core.config import Settings
from daimon.core.features.staged import StagedSwitch, switch_on
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Step = Callable[[AsyncSession, Settings, uuid.UUID], Awaitable[None]]


@dataclass(frozen=True)
class StagedLoop:
    switch: StagedSwitch
    name: str
    step: Step
    """One workspace's pass, in the transaction it is given."""


LOOPS: Final[tuple[StagedLoop, ...]] = (
    StagedLoop("github_user_access", "github_access_refresh", github_user_access.refresh_workspace),
)


@scheduler_step
async def run_staged_loop(
    loop: StagedLoop, sessionmaker: async_sessionmaker[AsyncSession], settings: Settings
) -> None:
    """One pass of `loop` over the workspaces that are not retired."""
    async with sessionmaker() as session:
        tenants = list(await session.scalars(select(Tenant.id).where(Tenant.retired_at.is_(None))))
    for tenant in tenants:
        async with sessionmaker() as session, session.begin():
            if await switch_on(session, tenant, loop.switch):
                await loop.step(session, settings, tenant)
