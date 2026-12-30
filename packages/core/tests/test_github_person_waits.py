"""A saved GitHub request keeps its wait owner through decisions and continuation."""

from __future__ import annotations

import re
import uuid
from pathlib import Path

import pytest
from daimon.core._models import Account
from daimon.core.stores.github_access_requests import (
    decline_admin_request,
    get_request,
    list_waiting,
    ready_and_continue,
    request_access,
    retire_open_request,
)
from daimon.core.stores.github_request_actions import (
    approve_connected_request,
    approve_connection_request,
)
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession


def test_waits_for_production_uses_do_not_grow() -> None:
    """A text-count tripwire for today's production uses, not proof of no writer."""
    root = Path(__file__).resolve().parents[3] / "packages"
    counts = {
        str(path.relative_to(root)): len(re.findall(r"\bwaits_for\b", path.read_text()))
        for path in root.rglob("*.py")
        if "tests" not in path.parts and re.search(r"\bwaits_for\b", path.read_text())
    }
    assert counts == {
        # Prefetch and render personal waits after sign-in.
        "adapters/mcp/daimon/adapters/mcp/oauth_github_personal.py": 2,
        "adapters/mcp/daimon/adapters/mcp/tools/github_requests.py": 1,
        "core/alembic/versions/0311_github_person_request.py": 2,
        "core/daimon/core/_models.py": 1,
        # The scheduler also finds direct-message admin waits to continue after a grant.
        "core/daimon/core/stores/github_access_requests.py": 13,
        # Classify the committed outcome of a sign-in under the request's lock.
        "core/daimon/core/stores/github_linked_request_outcomes.py": 1,
    }


async def _request(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    asker_id: uuid.UUID,
    agent_id: uuid.UUID,
    *,
    thread_id: str,
    repo_name: str = "one/repo",
    waits_for: str | None = None,
):
    return await request_access(
        session,
        tenant_id=tenant_id,
        requester_account_id=asker_id,
        requester_platform_user_id="person",
        platform="discord",
        parent_channel_id="channel",
        thread_id=thread_id,
        agent_id=agent_id,
        ma_agent_id="agent",
        agent_name="Helper",
        repo_name=repo_name,
        requested_work="Continue task",
        required_ability="write",
        is_admin=False,
        waits_for=waits_for,  # type: ignore[arg-type]
    )


async def test_person_wait_reuses_only_its_kind_and_does_not_use_admin_limit(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    asker = await make_account(db_session, tenant=tenant)
    agent_id = uuid.uuid4()
    first = await _request(db_session, tenant.id, asker.id, agent_id, thread_id="same")
    again = await _request(db_session, tenant.id, asker.id, agent_id, thread_id="same")
    assert again.id == first.id and again.waits_for is None
    personal = await _request(
        db_session, tenant.id, asker.id, agent_id, thread_id="same", waits_for="person"
    )
    assert personal.id != first.id and personal.waits_for == "person"
    assert (
        await get_request(db_session, tenant_id=tenant.id, request_id=first.id)
    ).status == "cancelled"
    repeated = await _request(
        db_session, tenant.id, asker.id, agent_id, thread_id="same", waits_for="person"
    )
    assert repeated.id == personal.id
    changed = await _request(
        db_session,
        tenant.id,
        asker.id,
        agent_id,
        thread_id="same",
        repo_name="two/repo",
        waits_for="person",
    )
    assert changed.id != personal.id
    assert (
        await get_request(db_session, tenant_id=tenant.id, request_id=personal.id)
    ).status == "cancelled"
    for index in range(4):
        await _request(
            db_session,
            tenant.id,
            asker.id,
            agent_id,
            thread_id=f"person-{index}",
            waits_for="person",
        )
    admin = [
        await _request(db_session, tenant.id, asker.id, agent_id, thread_id=f"admin-{index}")
        for index in range(2)
    ]
    with pytest.raises(ValueError, match="already have requests"):
        await _request(db_session, tenant.id, asker.id, agent_id, thread_id="admin-3")
    after_limit = await _request(
        db_session,
        tenant.id,
        asker.id,
        agent_id,
        thread_id="person-after-limit",
        waits_for="person",
    )
    assert after_limit.waits_for == "person"
    waiting = await list_waiting(
        db_session, tenant_id=tenant.id, visible_agent_ids=frozenset({agent_id})
    )
    assert {row.id for row in waiting} == {row.id for row in admin}


async def test_admin_decisions_refuse_person_wait_without_changes(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    asker = await make_account(db_session, tenant=tenant)
    admin_id = uuid.uuid4()
    db_session.add(Account(id=admin_id, tenant_id=tenant.id, role="admin"))
    await db_session.flush()
    request = await _request(
        db_session, tenant.id, asker.id, uuid.uuid4(), thread_id="person", waits_for="person"
    )
    for action in (approve_connected_request, approve_connection_request):
        with pytest.raises(ValueError, match="This request isn't waiting for an admin"):
            await action(
                db_session, tenant_id=tenant.id, request_id=request.id, account_id=admin_id
            )
    with pytest.raises(ValueError, match="This request isn't waiting for an admin"):
        await decline_admin_request(
            db_session, tenant_id=tenant.id, request_id=request.id, expected="open"
        )
    saved = await get_request(db_session, tenant_id=tenant.id, request_id=request.id)
    assert saved is not None and saved.status == "open" and saved.approved_by_account_id is None
    assert await get_continuation(db_session, idempotency_key=request.id) is None


@pytest.mark.parametrize("waits_for", [None, "person"])
async def test_answer_retires_either_kind_without_continuation(
    db_session: AsyncSession, waits_for: str | None
) -> None:
    tenant = await make_tenant(db_session)
    asker = await make_account(db_session, tenant=tenant)
    agent_id = uuid.uuid4()
    request = await _request(
        db_session, tenant.id, asker.id, agent_id, thread_id="thread", waits_for=waits_for
    )
    args = dict(
        tenant_id=tenant.id,
        platform="discord",
        thread_id="thread",
        requester_account_id=asker.id,
        agent_id=agent_id,
    )
    assert await retire_open_request(db_session, **args)  # type: ignore[arg-type]
    assert not await retire_open_request(db_session, **args)  # type: ignore[arg-type]
    assert not await ready_and_continue(db_session, tenant_id=tenant.id, request_id=request.id)
    assert (
        await get_request(db_session, tenant_id=tenant.id, request_id=request.id)
    ).status == "cancelled"
    assert await get_continuation(db_session, idempotency_key=request.id) is None


async def test_recorded_continuation_survives_later_answer(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    asker = await make_account(db_session, tenant=tenant)
    agent_id = uuid.uuid4()
    request = await _request(
        db_session, tenant.id, asker.id, agent_id, thread_id="thread", waits_for="person"
    )
    assert await ready_and_continue(db_session, tenant_id=tenant.id, request_id=request.id)
    assert not await retire_open_request(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="thread",
        requester_account_id=asker.id,
        agent_id=agent_id,
    )
    assert (
        await get_request(db_session, tenant_id=tenant.id, request_id=request.id)
    ).status == "ready"
    assert await get_continuation(db_session, idempotency_key=request.id) is not None
