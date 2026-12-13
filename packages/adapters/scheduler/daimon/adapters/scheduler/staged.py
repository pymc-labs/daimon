"""The scheduler loops of the staged switches, each a pass over the workspaces where it is On.

A staged switch's build adds its loop by giving its own module's step (`_DECLARED`); `main`
runs each registered loop on its own loop, so a new one needs no change there. A step that
is not built yet (None) registers nothing, so the scheduler does no work for it at all.

A registered loop's tick is one indexed read that finds the workspaces whose switch may be On
(`_maybe_on`); while it is Off everywhere that read finds none, and nothing else runs. Each
workspace found gets its own transaction, where `switch_on` decides; Report only and Off run
nothing.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import Final

from daimon.adapters.scheduler.boundary import scheduler_step
from daimon.core import github_user_access
from daimon.core._models import FeatureValue, Tenant
from daimon.core.config import Settings
from daimon.core.features.deployment import deployment_value
from daimon.core.features.registry import FEATURES
from daimon.core.features.staged import StagedSwitch, switch_on
from sqlalchemy import exists, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Step = Callable[[AsyncSession, Settings, uuid.UUID], Awaitable[None]]


@dataclass(frozen=True)
class StagedLoop:
    switch: StagedSwitch
    name: str
    step: Step
    """One workspace's pass, in the transaction it is given."""


def registered(declared: Iterable[tuple[StagedSwitch, str, Step | None]]) -> tuple[StagedLoop, ...]:
    """The declared loops whose step is built."""
    return tuple(StagedLoop(s, name, step) for s, name, step in declared if step is not None)


_DECLARED: Final[tuple[tuple[StagedSwitch, str, Step | None], ...]] = (
    ("github_user_access", "github_access_refresh", github_user_access.refresh_workspace),
)
LOOPS: Final[tuple[StagedLoop, ...]] = registered(_DECLARED)


async def _maybe_on(session: AsyncSession, switch: StagedSwitch) -> list[uuid.UUID]:
    """The live workspaces whose switch may be On, in one read: every one when the server
    sets it On, else those with a workspace row set On. `switch_on` has the last word."""
    query = select(Tenant.id).where(Tenant.retired_at.is_(None))
    server = deployment_value(None, FEATURES[switch])
    if server is None or server.value in ("off", "shadow"):
        query = query.where(
            exists().where(
                FeatureValue.tenant_id == Tenant.id,
                FeatureValue.tier == "workspace",
                FeatureValue.key == switch,
                FeatureValue.value == "on",
            )
        )
    return list(await session.scalars(query))


@scheduler_step
async def run_staged_loop(
    loop: StagedLoop, sessionmaker: async_sessionmaker[AsyncSession], settings: Settings
) -> None:
    """One pass of `loop` over the workspaces where its switch is On."""
    async with sessionmaker() as session:
        tenants = await _maybe_on(session, loop.switch)
    for tenant in tenants:
        async with sessionmaker() as session, session.begin():
            if await switch_on(session, tenant, loop.switch):
                await loop.step(session, settings, tenant)
