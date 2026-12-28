"""The reads the staged switches' scheduler loops make across workspaces.

The feature resolver decides for each agent; this narrows a pass to workspaces with
an On or Report only row at either workspace or agent tier.
"""

from __future__ import annotations

import uuid

from daimon.core._models import FeatureValue, Tenant
from sqlalchemy import exists, select
from sqlalchemy.ext.asyncio import AsyncSession


async def live_tenants_maybe_on(
    session: AsyncSession, *, key: str, on_for_all: bool, include_shadow: bool = False
) -> list[uuid.UUID]:
    """The workspaces not retired whose `key` may be On: every one when the server sets it On
    (`on_for_all`), else those with a workspace row set On."""
    query = select(Tenant.id).where(Tenant.retired_at.is_(None))
    if not on_for_all:
        query = query.where(
            exists().where(
                FeatureValue.tenant_id == Tenant.id,
                FeatureValue.tier.in_(("workspace", "agent") if include_shadow else ("workspace",)),
                FeatureValue.key == key,
                FeatureValue.value.in_(("on", "shadow") if include_shadow else ("on",)),
            )
        )
    return list(await session.scalars(query))
