"""`start_fresh_without_repos`: the one way past an unknown GitHub answer, by the person's press."""

from __future__ import annotations

import uuid

from daimon.core.github_fresh_start import start_fresh_without_repos
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.thread_sessions import get_thread_session_by_id
from daimon.testing.factories import make_account, make_tenant, make_thread_session
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def test_a_press_starts_fresh_once_and_runs_the_refused_message_again(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session, tenant=tenant, account=account, thread_id="T1", ma_agent_id="agent_1"
    )
    await db_session.commit()

    async def press(by: uuid.UUID, mapping_id: uuid.UUID = row.id) -> str:
        async with db_session_factory.begin() as session:
            return await start_fresh_without_repos(
                session,
                mapping_id=mapping_id,
                account_id=by,
                platform="discord",
                parent_channel_id="C1",
                requester_external_user_id="u-1",
                requested_work="what changed in the repo?",
            )

    assert await press(other.id) == "gone", "only the conversation's own person"
    assert await press(account.id, uuid.uuid4()) == "gone"
    assert await press(account.id) == "started"
    assert await press(account.id) == "already_started", "a second press queues nothing"

    async with db_session_factory() as session:
        current = await get_thread_session_by_id(session, id=row.id)
        queued = await get_continuation(
            session, idempotency_key=uuid.uuid5(row.id, "start-fresh-without-repos")
        )
    assert current is not None and current.fresh_start_requested_at is not None
    assert queued is not None
    assert (queued.thread_id, queued.target_ma_agent_id, queued.requested_work) == (
        "T1",
        "agent_1",
        "what changed in the repo?",
    )
    assert queued.requester_account_id == account.id and queued.attended
