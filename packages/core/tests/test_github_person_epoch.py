"""A switch-on mark is shared by requests in separate database sessions."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

from daimon.core.github_person_epoch import person_access_epoch, stale_for_person_access
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2026, 12, 28, 12, tzinfo=UTC)


async def test_switch_on_is_one_epoch_until_a_request_sees_off(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    db_session_factory = committing_sessionmaker
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
    agent_id = uuid.uuid4()
    first, second = await asyncio.gather(
        person_access_epoch(db_session_factory, tenant.id, agent_id, "on", now=NOW),
        person_access_epoch(
            db_session_factory, tenant.id, agent_id, "on", now=NOW + timedelta(seconds=1)
        ),
    )
    assert first == second
    assert stale_for_person_access(None, first)
    assert not stale_for_person_access(first, first)
    assert not stale_for_person_access(first, None)
    assert (
        await person_access_epoch(
            db_session_factory, tenant.id, agent_id, "on", now=NOW + timedelta(seconds=2)
        )
        == first
    )
    assert (
        await person_access_epoch(
            db_session_factory, tenant.id, agent_id, "off", now=NOW + timedelta(seconds=3)
        )
        is None
    )
    third = await person_access_epoch(
        db_session_factory, tenant.id, agent_id, "on", now=NOW + timedelta(seconds=4)
    )
    assert third != first
