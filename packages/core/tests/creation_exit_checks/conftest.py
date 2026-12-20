from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from daimon.testing.db import DatabasePreflight, build_test_engine, require_owned_sessionmaker
from sqlalchemy.ext.asyncio import AsyncEngine


@pytest_asyncio.fixture(loop_scope="session")
async def bounded_engine(
    db_preflight: DatabasePreflight, db_engine: AsyncEngine, db_schema: str, request
) -> AsyncIterator[AsyncEngine]:
    engine = build_test_engine(
        db_preflight.url,
        db_schema,
        pool_size=request.param,
        max_overflow=0,
        pool_timeout=0.075,
        pool_pre_ping=True,
    )
    require_owned_sessionmaker(engine)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture(autouse=True)
def exit_evidence(record_property):
    from .evidence import EVIDENCE

    observations = []
    recorded = EVIDENCE.set(observations)
    try:
        yield
    finally:
        for verdict, detail in observations:
            record_property("boundary", f"{verdict}: {detail}")
        EVIDENCE.reset(recorded)
