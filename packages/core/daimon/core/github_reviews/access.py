"""One feature decision for GitHub review admission and execution."""

from __future__ import annotations

import uuid

from daimon.core.config import Settings
from daimon.core.features.snapshot import FeaturePlace, feature_in
from sqlalchemy.ext.asyncio import AsyncSession


async def reviews_on(session: AsyncSession, settings: Settings, tenant_id: uuid.UUID) -> bool:
    """The paying workspace's switch, read fresh for each new or queued ask."""
    return (
        await feature_in(session, settings, FeaturePlace(tenant_id, "github"), "github_reviews")
    ).value == "on"
