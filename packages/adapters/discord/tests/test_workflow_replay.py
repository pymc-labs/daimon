"""A restart reads a channel's history again. A mention of Daimon in it that had answered a
workflow's question does nothing more: it starts no run and no turn, and answers nothing.

The workflow, its questions and the answer are real rows; the turn is recorded, not run.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.core._models import WorkflowRun, WorkflowWait
from daimon.core.stores import accounts, tenants, workflow_waits
from daimon.core.stores.discord_message_admissions import claim_message
from daimon.testing.builders import provision_workspace
from daimon.testing.factories import make_platform_principal
from daimon.testing.workflows import World, make_settings, make_world
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import make_bot
from .test_bot import (
    _AsyncIter,
    _finish_bot_work,
    _make_channel_message,
    _make_runtime,
    _make_thread_message_for_bot,
)

type Sessions = async_sessionmaker[AsyncSession]

GUILD, PERSON, CHANNEL, THREAD, ASKED = 801000190, 111, 789, 5555, 4242


def _bot(sessions: Sessions) -> Any:
    runtime: Any = _make_runtime(sessions)
    runtime.settings.workflows = make_settings().workflows
    runtime.settings.features = {"workflows": "on", "workflow_mentions": "on"}
    runtime.settings.discord.startup_replay_minutes = 15
    runtime.settings.discord.startup_replay_channels_per_guild = 25
    runtime.settings.discord.startup_replay_messages_per_channel = 100
    bot = make_bot(runtime)
    bot._handle_mention = AsyncMock()
    return bot


async def _asks(sessions: Sessions, *, in_thread: bool) -> tuple[World, Any]:
    """A run that asks "a", then "b"; any mention of Daimon in the channel starts another."""
    tenant_id = (await provision_workspace(sessions, str(GUILD))).tenant_id
    ask = {"kind": "approval", "approvers": ["thread"], "deliver": "thread"}
    nodes = {"a": {**ask, "next": "b"}, "b": {**ask, "next": "f"}, "f": {"kind": "finish"}}
    tag = {"id": "tag", "kind": "mention", "channels": [str(CHANNEL)]}
    async with sessions() as session:
        tenant = await tenants.get_tenant(session, tenant_id)
        world = await make_world(
            session, nodes, "a", home=str(CHANNEL), tenant=tenant, spec_fields={"triggers": [tag]}
        )
        owner = await accounts.get_account(session, world.owner)
        assert tenant is not None and owner is not None
        await make_platform_principal(
            session, platform="discord", external_id=str(PERSON), tenant=tenant, account=owner
        )
        await session.commit()
    run = await world.run()

    async def asked(key: str) -> None:
        wait_id = await world.park(run.id, key, datetime.now(UTC))
        async with sessions.begin() as session:
            await workflow_waits.record_post(
                session,
                tenant_id=tenant_id,
                wait_id=wait_id,
                platform="discord",
                channel_id=str(THREAD if in_thread else CHANNEL),
                thread_id=str(THREAD) if in_thread else None,
                message_id=str(ASKED if key == "a" else ASKED + 1),
                addressee_account_id=None,
            )

    return world, asked


def _says(content: str, *, in_thread: bool, later: int = 1) -> Any:
    make = _make_thread_message_for_bot if in_thread else _make_channel_message
    message: Any = make(content=content, guild_id=GUILD, author_id=PERSON)
    message.id = discord.utils.time_snowflake(datetime.now(UTC)) + later
    message.webhook_id = message.edited_at = None
    message.attachments = []
    message.jump_url = "https://discord.com/channels/1/2/3"
    message.channel.jump_url = "https://discord.com/channels/1/2"
    message.reply = AsyncMock()
    message.reference = None
    if not in_thread:
        message.reference = MagicMock(spec=discord.MessageReference)
        message.reference.message_id = ASKED
        message.reference.type = discord.MessageReferenceType.reply
        message.reference.resolved = None
    return message


async def _restart(sessions: Sessions, message: Any) -> Any:
    """The next process reads the history of the channel `message` is in."""
    bot, channel = _bot(sessions), message.channel
    channel.guild = message.guild
    channel.history = MagicMock(return_value=_AsyncIter([message]))
    bot.get_channel = MagicMock(return_value=channel)
    bot._connection._guilds = {GUILD: message.guild}
    try:
        async with asyncio.timeout(10):
            await bot._replay_missed_messages()
    finally:
        await _finish_bot_work(bot)
    channel.history.assert_called_once()
    return bot


async def _outcome(sessions: Sessions) -> tuple[int, list[str]]:
    """How many runs a mention started, and each question's state in order."""
    async with sessions() as session:
        started = select(func.count()).where(WorkflowRun.trigger_kind == "mention")
        waits = select(WorkflowWait.status).order_by(WorkflowWait.opened_at)
        return (await session.execute(started)).scalar_one(), list(await session.scalars(waits))


async def _recently_used(sessions: Sessions, world: World, message: Any) -> None:
    """Only a channel with a recent message is read."""
    async with sessions.begin() as session:
        assert await claim_message(
            session,
            tenant_id=world.tenant_id,
            channel_id=str(message.channel.id),
            message_id="1",
            owner_key=1,
        )


@pytest.mark.parametrize("in_thread", [True, False])
@pytest.mark.parametrize("b_is_open", [True, False])
async def test_an_answer_in_the_history_does_nothing_more(
    db_session_factory: Sessions, in_thread: bool, b_is_open: bool
) -> None:
    world, asked = await _asks(db_session_factory, in_thread=in_thread)
    await asked("a")
    message = _says("<@999> approve", in_thread=in_thread)
    await _recently_used(db_session_factory, world, message)
    live = _bot(db_session_factory)
    await live.on_message(message)
    assert await _outcome(db_session_factory) == (0, ["completed"]), "it answered"
    if b_is_open:
        await asked("b")

    bot = await _restart(db_session_factory, message)
    bot._handle_mention.assert_not_awaited()
    left = ["completed", "waiting"] if b_is_open else ["completed"]
    assert await _outcome(db_session_factory) == (0, left)
    message.reply.assert_not_awaited()


async def test_an_old_message_is_still_not_offered_to_an_open_question(
    db_session_factory: Sessions,
) -> None:
    """Control: one that was missed starts the workflow it mentions, and answers nothing."""
    world, asked = await _asks(db_session_factory, in_thread=True)
    await asked("a")
    message = _says("<@999> approve", in_thread=True)
    await _recently_used(db_session_factory, world, message)
    await _restart(db_session_factory, message)
    started, questions = await _outcome(db_session_factory)
    assert (started, questions) == (1, ["waiting"])
