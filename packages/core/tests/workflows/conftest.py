from __future__ import annotations

from collections.abc import AsyncIterator

import pytest_asyncio
from daimon.testing.db import sibling_nullpool_engine
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


@pytest_asyncio.fixture
async def apart_sm(db_engine: AsyncEngine) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Sessions that each hold their own connection, as two service processes do."""
    engine = sibling_nullpool_engine(db_engine)
    try:
        yield async_sessionmaker(bind=engine, expire_on_commit=False)
    finally:
        await engine.dispose()
