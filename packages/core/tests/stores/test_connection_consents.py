"""A person's yes to one agent in one conversation, and how it ends."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core.privacy import collect_purge_preview
from daimon.core.purge import purge_account
from daimon.core.stores.connection_consents import ConsentKey, allow, is_allowed
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    make_thread_session,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def test_a_yes_holds_for_its_own_key_alone_and_ends_for_each_reason(
    db_session: AsyncSession,
) -> None:
    """Claim 14, then each end: 24 hours, a newer session, a block."""
    tenant = await make_tenant(db_session)
    ana, ben = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    key = ConsentKey(tenant.id, ana.id, "agent_1", "discord", "t1")
    now = datetime.now(UTC)
    await allow(db_session, key)
    assert await is_allowed(db_session, key, now=now)
    for other in (
        replace(key, account_id=ben.id),
        replace(key, agent_id="agent_2"),
        replace(key, platform="web"),
        replace(key, thread_id="t2"),
        replace(key, tenant_id=(await make_tenant(db_session)).id),
    ):
        assert not await is_allowed(db_session, other, now=now), f"{other} was never allowed"

    assert await is_allowed(db_session, key, now=now + timedelta(hours=23))
    assert not await is_allowed(db_session, key, now=now + timedelta(hours=25)), "a day passed"

    session = {"tenant": tenant, "account": ana}
    await make_thread_session(
        db_session, **session, thread_id="t1", created_at=now - timedelta(hours=1)
    )
    assert await is_allowed(db_session, key, now=now), "the session it was given in"
    fresh = replace(key, thread_id="t3")
    await allow(db_session, fresh)
    await make_thread_session(
        db_session, **session, thread_id="t3", created_at=now + timedelta(minutes=5)
    )
    assert not await is_allowed(db_session, fresh, now=now), "the conversation started over"

    other_agent = replace(key, agent_id="agent_2")
    await allow(db_session, other_agent)
    for value, holds in (("ask", True), ("on", True), ("off", False)):
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("agent", agent_id="agent_1"),
            key="agent_connections",
            value=value,
            set_by=None,
            surface="cli",
        )
        assert await is_allowed(db_session, key, now=now) is holds, f"after {value}"
    assert await is_allowed(db_session, other_agent, now=now), "another agent's block"


@pytest.mark.parametrize("blank", ["agent_id", "platform", "thread_id"])
async def test_a_key_with_a_part_missing_is_refused(db_session: AsyncSession, blank: str) -> None:
    tenant = await make_tenant(db_session)
    key = ConsentKey(tenant.id, tenant.id, "agent_1", "discord", "t1")
    with pytest.raises(ValueError, match="names its agent"):
        replace(key, **{blank: ""})  # type: ignore[arg-type]


async def test_erasure_shows_and_deletes_the_persons_own(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    ana, ben = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    await make_platform_principal(
        db_session, platform="discord", external_id="730000000000000021", tenant=tenant, account=ana
    )
    keys = [ConsentKey(tenant.id, who.id, "agent_1", "discord", "t1") for who in (ana, ben)]
    for key in keys:
        await allow(db_session, key)
    await db_session.flush()
    preview = await collect_purge_preview(sm=db_session_factory, account_id=ana.id)
    report = (
        await purge_account(sm=db_session_factory, account_id=ana.id, doors=(), confirmation=None)
    ).db
    assert (preview.connection_consents.count, report.connection_consents) == (1, 1)
    now = datetime.now(UTC)
    assert [await is_allowed(db_session, key, now=now) for key in keys] == [False, True]
