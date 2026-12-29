"""The personal GitHub page entry follows the resolved workspace and agent switch."""

from __future__ import annotations

import pytest
from daimon.core.features.deployment import env_features
from daimon.core.features.staged import personal_link_offered
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession


async def test_personal_link_offered_at_workspace_and_agent_tiers(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    assert not await personal_link_offered(db_session, tenant.id)

    async def set_value(target: FeatureTarget, value: str, *, locked: bool = False) -> None:
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=target,
            key="github_user_access",
            value=value,
            locked=locked,
            set_by=None,
            surface="cli",
        )

    await set_value(FeatureTarget("workspace"), "shadow")
    await set_value(FeatureTarget("agent", agent_id="one"), "shadow")
    assert not await personal_link_offered(db_session, tenant.id)
    await set_value(FeatureTarget("agent", agent_id="one"), "on")
    assert await personal_link_offered(db_session, tenant.id)
    await set_value(FeatureTarget("agent", agent_id="one"), "off")
    await set_value(FeatureTarget("workspace"), "on")
    assert await personal_link_offered(db_session, tenant.id)
    await set_value(FeatureTarget("workspace"), "off", locked=True)
    await set_value(FeatureTarget("agent", agent_id="one"), "on")
    assert not await personal_link_offered(db_session, tenant.id)


async def test_personal_link_offered_by_deployment_and_stopped_by_lock(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant = await make_tenant(db_session)
    monkeypatch.setenv("DAIMON_FEATURES__GITHUB_USER_ACCESS", "on")
    env_features.cache_clear()
    try:
        assert await personal_link_offered(db_session, tenant.id)
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="off",
            locked=True,
            set_by=None,
            surface="cli",
        )
        assert not await personal_link_offered(db_session, tenant.id)
    finally:
        env_features.cache_clear()


@pytest.mark.parametrize(("workspace", "offered"), [(None, True), ("off", False)])
async def test_agent_on_respects_workspace_ceiling(
    db_session: AsyncSession, workspace: str | None, offered: bool
) -> None:
    tenant = await make_tenant(db_session)
    if workspace is not None:
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value=workspace,
            set_by=None,
            surface="cli",
        )
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("agent", agent_id="one"),
        key="github_user_access",
        value="on",
        set_by=None,
        surface="cli",
    )
    assert await personal_link_offered(db_session, tenant.id) is offered


async def test_deployment_lock_prevents_workspace_offer(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant = await make_tenant(db_session)
    monkeypatch.setenv("DAIMON_FEATURES__GITHUB_USER_ACCESS", "off:locked")
    env_features.cache_clear()
    try:
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
        assert not await personal_link_offered(db_session, tenant.id)
    finally:
        env_features.cache_clear()
