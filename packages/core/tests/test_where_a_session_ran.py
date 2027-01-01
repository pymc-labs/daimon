"""A session ran in one channel and may be billed to another: each reader of the place asks
where it ran, and still refuses or misses the one that is not it."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core.channel_backend import effective_thread_backend
from daimon.core.stores.discord_message_admissions import replay_channels
from daimon.core.stores.domain import SessionPlace
from daimon.core.stores.mux_state import recent_shared_chat_threads
from daimon.core.stores.thread_sessions import (
    create_thread_session,
    recorded_thread_parents,
    thread_in_channel,
)
from daimon.core.stores.watches import live_conversation
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from mux.errors import ScopeViolation
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.parametrize(
    ("place", "ran_in", "elsewhere"),
    [
        (SessionPlace("discord", "100", "300"), "100", "200"),
        # Made before places were recorded: the billed channel is all that is known.
        (None, "200", "100"),
    ],
    ids=["place recorded", "older session"],
)
async def test_a_thread_is_where_it_ran_not_where_it_is_billed(
    db_session: AsyncSession, place: SessionPlace | None, ran_in: str, elsewhere: str
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="maya", tenant=tenant, account=account
    )
    await create_thread_session(
        db_session, tenant_id=tenant.id, platform="discord", thread_id="300",
        account_id=account.id, ma_session_id="sesn_1", ma_agent_id="agent_1",
        channel_id="200", budget_channel_id="200", place=place,
    )  # fmt: skip

    async def backend(channel: str) -> str:
        return await effective_thread_backend(
            db_session, tenant_id=tenant.id, platform="discord", channel_id=channel,
            thread_id="300", caller_id="maya",
        )  # fmt: skip

    assert await backend(ran_in) == "anthropic"
    with pytest.raises(ScopeViolation, match="session history differs from authorized channel"):
        await backend(elsewhere)

    found = [
        await thread_in_channel(
            db_session, tenant_id=tenant.id, platform="discord", channel_id=channel,
            thread_key="300",
        )
        for channel in (ran_in, elsewhere)
    ]  # fmt: skip
    assert found == [True, False]
    assert await recorded_thread_parents(db_session, tenant_id=tenant.id, thread_ids=["300"]) == {
        "300": frozenset({ran_in})
    }
    live = await live_conversation(
        db_session, tenant_id=tenant.id, platform="discord", channel_id=ran_in, thread_id="300",
        account_id=account.id, agent_id="agent_1",
    )  # fmt: skip
    assert live is not None and live.channel_id == ran_in
    hour_ago = datetime.now(UTC) - timedelta(hours=1)
    assert await recent_shared_chat_threads(
        db_session, tenant_id=tenant.id, agent_id="agent_1", since=hour_ago,
        owners={str(account.id), str(uuid.uuid4())},
    ) == {("discord", ran_in, "300")}  # fmt: skip

    # After a restart only a server's channels are read again: a newer direct message, here one
    # billed to the same channel, takes none of their places.
    await create_thread_session(
        db_session, tenant_id=tenant.id, platform="discord", thread_id="dm:maya",
        account_id=account.id, ma_session_id="sesn_2", ma_agent_id="agent_1",
        channel_id="200", budget_channel_id="200", place=SessionPlace("discord", "900", "dm:maya"),
    )  # fmt: skip
    for thread, minutes in (("300", 30), ("dm:maya", 1)):
        await db_session.execute(
            text("UPDATE thread_sessions SET updated_at = :at WHERE thread_id = :thread"),
            {"at": datetime.now(UTC) - timedelta(minutes=minutes), "thread": thread},
        )

    async def replayed(limit: int) -> list[str]:
        found = await replay_channels(db_session, tenant_id=tenant.id, cutoff=hour_ago, limit=limit)
        return [channel for channel, _ in found]

    assert await replayed(25) == [ran_in, "300"]
    assert await replayed(1) == [ran_in]
