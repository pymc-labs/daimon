"""One feature decision for GitHub review admission and execution."""

from __future__ import annotations

import uuid

from daimon.core.config import Settings
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.stores.tenants import live_tenant_ids
from sqlalchemy import literal, select
from sqlalchemy.ext.asyncio import AsyncSession


async def reviews_on(session: AsyncSession, settings: Settings, tenant_id: uuid.UUID) -> bool:
    """The paying workspace's switch, read fresh for each new or queued ask."""
    if not await session.scalar(
        select(literal(True)).where(literal(tenant_id).in_(live_tenant_ids()))
    ):
        return False
    return (
        await feature_in(session, settings, FeaturePlace(tenant_id, "github"), "github_reviews")
    ).value == "on"
