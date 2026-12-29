"""A sign-in's selected mode must still hold when its continuation commits."""

from __future__ import annotations

import uuid

import pytest
from daimon.core.features.staged import github_person_mode
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    get_request,
    ready_and_continue,
    request_access,
)
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.asyncio
async def test_sign_in_off_selection_cannot_close_admin_wait_after_switch_goes_on(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        agent_id = uuid.uuid4()
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=account.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="room",
            thread_id="thread",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue the task",
            required_ability="write",
            is_admin=False,
        )
    # This first transaction is the sign-in's selection, before it prepares access.
    async with committing_sessionmaker() as session:
        assert await github_person_mode(session, tenant.id, agent_id) == "off"
    # The switch changes while the sign-in is still preparing its continuation.
    async with committing_sessionmaker.begin() as session:
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
    async with committing_sessionmaker.begin() as session:
        assert not await ready_and_continue(
            session,
            tenant_id=tenant.id,
            request_id=request.id,
            allowed_modes=frozenset(("off", "shadow")),
        )
    async with committing_sessionmaker() as session:
        current = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert current is not None and current.status == "open"
        assert await get_continuation(session, idempotency_key=request.id) is None
