"""The reads the staged switches' scheduler loops make across workspaces.

`daimon.core.features.staged.switch_on` decides for one workspace; this narrows a pass to
the workspaces where it may say On, in one read.
"""

from __future__ import annotations

import uuid

from daimon.core._models import FeatureValue, Tenant
from sqlalchemy import exists, select
from sqlalchemy.ext.asyncio import AsyncSession


async def live_tenants_maybe_on(
    session: AsyncSession, *, key: str, on_for_all: bool
) -> list[uuid.UUID]:
    """The workspaces not retired whose `key` may be On: every one when the server sets it On
    (`on_for_all`), else those with a workspace row set On."""
    query = select(Tenant.id).where(Tenant.retired_at.is_(None))
    if not on_for_all:
        query = query.where(
            exists().where(
                FeatureValue.tenant_id == Tenant.id,
                FeatureValue.tier == "workspace",
                FeatureValue.key == key,
                FeatureValue.value == "on",
            )
        )
    return list(await session.scalars(query))
