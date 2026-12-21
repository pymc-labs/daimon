"""Shared fixtures for top-level integration tests."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from decimal import Decimal

import pytest
import pytest_asyncio
from daimon.core.db import build_session_factory
from daimon.core.stores import tenant_ledger
from daimon.testing.db import DatabasePreflight, build_test_engine, require_owned_sessionmaker
from daimon.testing.db import db_clean as db_clean
from daimon.testing.db import db_engine as db_engine
from daimon.testing.db import db_schema as db_schema
from daimon.testing.db import db_session as db_session
from daimon.testing.db import db_session_factory as db_session_factory
from daimon.testing.factories import make_tenant
from daimon.testing.pytest_plugin import plain_cards as plain_cards
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


@pytest_asyncio.fixture
async def schema_engine(
    db_preflight: DatabasePreflight,
    db_test_schema: str,
    db_clean: None,  # orders the seed after target preparation
) -> AsyncIterator[tuple[AsyncEngine, async_sessionmaker[AsyncSession], uuid.UUID]]:
    """Own pooled engine on the selected schema + sessionmaker, seeded with a funded tenant.

    Used by the routines end-to-end suite, whose scheduler ``run`` is invoked
    with this engine via ``_engine_override`` so it shares the schema with the
    test body's seed/verify code. It is a separate pooled engine (not
    ``db_engine``) because the scheduler holds an advisory-lock connection
    plus sessions at once. Every connection is pinned to the prepared test schema.
    """
    engine = build_test_engine(db_preflight.url, db_test_schema, pool_pre_ping=True)
    try:
        require_owned_sessionmaker(engine)
        sm = build_session_factory(engine)

        # Fund the tenant so scheduled fires pass the balance check.
        async with sm() as s, s.begin():
            tenant = await make_tenant(s, platform="discord", workspace_id="e2e-guild-a")
            tenant_id = tenant.id
            await tenant_ledger.insert_entry(
                s,
                tenant_id=tenant_id,
                delta_usd=Decimal("100"),
                reason="test-seed",
                idempotency_key=f"test-seed:{tenant_id}",
            )

        yield engine, sm, tenant_id
    finally:
        await engine.dispose()


@pytest.fixture(autouse=True)
def _ephemeral_scheduler_health_port(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bind the scheduler liveness responder to an OS-assigned free port.

    Integration tests that boot the real scheduler ``run()`` start its liveness
    responder, which binds ``DAIMON_SCHEDULER__HEALTH_PORT`` (default 8082). The
    default is a fixed port, so under pytest-xdist (``-n auto``) two worker
    processes running scheduler tests at once collide with EADDRINUSE. Port 0
    lets the OS assign a distinct free port per worker, keeping the production
    liveness path exercised while staying parallel-safe.
    """
    monkeypatch.setenv("DAIMON_SCHEDULER__HEALTH_PORT", "0")
