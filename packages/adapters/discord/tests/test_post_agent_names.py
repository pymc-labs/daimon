"""Recorded bot authors survive mixed history and provider lookup failures."""

from __future__ import annotations

from types import SimpleNamespace
from typing import cast

import discord
import httpx
import pytest
from daimon.adapters.discord.post_agent_names import PostAgentNames
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.agent_posts import record_post
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _message(number: int, *, channel: int = 200, bot: bool = True) -> discord.Message:
    return cast(
        discord.Message,
        SimpleNamespace(
            id=number, channel=SimpleNamespace(id=channel), author=SimpleNamespace(bot=bot)
        ),
    )


@pytest.mark.parametrize("list_fails", [False, True])
async def test_history_names_two_agents_in_one_batch_and_degrades_without_the_catalogue(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    list_fails: bool,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    for number, channel, agent_id in (
        (1, "200", "agent-a"),
        (2, "200", "agent-b"),
        (4, "100", "agent-a"),
    ):
        await record_post(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            channel_id=channel,
            message_id=str(number),
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id),
        )
    await db_session.commit()
    agents = [
        ma_agent(id=agent_id, name=name, tenant_id=tenant.id)
        for agent_id, name in (("agent-a", "Alpha"), ("agent-b", "Beta"))
    ]
    router = MARouter()
    router.add(
        "GET",
        r"/v1/agents",
        lambda *_: (
            httpx.Response(503)
            if list_fails
            else list_response([agent.model_dump(mode="json") for agent in agents])
        ),
    )
    reads = 0
    bind = db_session_factory.kw["bind"]

    def count_reads(_conn, _cursor, statement, _params, _context, _many):
        nonlocal reads
        if "FROM agent_posted_messages" in statement:
            reads += 1

    event.listen(bind.sync_connection, "before_cursor_execute", count_reads)
    try:
        async with build_fake_anthropic(router.dispatch) as anthropic:
            names = PostAgentNames(db_session_factory, anthropic, tenant.id)
            messages = [_message(1), _message(2), _message(3), _message(4, channel=100)]
            await names.prepare(messages)
            found = [await names(message) for message in messages]
    finally:
        event.remove(bind.sync_connection, "before_cursor_execute", count_reads)
    assert reads == 2, "the thread and parent each need one database read"
    assert found == ([None] * 4 if list_fails else ["Alpha", "Beta", None, "Alpha"])
