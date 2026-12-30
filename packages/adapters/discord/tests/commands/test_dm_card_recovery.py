"""A reply in a direct message leaves a row for the next start to repair its card by.

Every row is real, and so is the card's own Stop button. Only Discord is a fake.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from secrets import randbits
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.card import DM_RESTARTED_TEXT, TURN_RESTARTED_TITLE
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.turn_card_recovery import reconcile_turn_card_intent
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.config import McpSettings
from daimon.core.discord_card import component_text
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.turn_card_intents import (
    create_turn_card_intent,
    get_turn_card_intent,
    list_recoverable_turn_card_intents,
)
from daimon.testing.hang_limit import hang_limit
from daimon.testing.turn_fakes import deps_for
from sqlalchemy import text

from .test_cold_direct_messages import dm_channel, private_reply
from .test_cold_dm_real_path import _typed, active
from .test_cold_dm_real_path import real_dm as real_dm
from .test_dm_identity_card import _Running  # pyright: ignore[reportPrivateUsage]

ROUTE = 555


async def _rows(real_dm: Any) -> list[Any]:
    async with real_dm.factory() as session:
        return list(
            (
                await session.execute(
                    text(
                        "SELECT id, thread_id, channel_id, message_id, status, owner_key "
                        "FROM turn_card_intents ORDER BY created_at"
                    )
                )
            ).all()
        )


async def _revoke(real_dm: Any) -> None:
    policy = TenantAccessPolicy(agent_rules={"daimon": AgentRule(runs_in=("123",))})
    async with real_dm.factory.begin() as session:
        await set_access_policy(session, tenant_id=real_dm.tenants[0].id, policy=policy)


@pytest.mark.parametrize("ending", ["answered", "stopped", "refused", "failed"])
async def test_a_reply_is_written_down_before_its_card_and_closed_whenever_it_ends(
    real_dm: Any, ending: str
) -> None:
    cog, owner = real_dm.cog, randbits(30)
    cog.bot.runtime.owner_key = owner
    seen: list[Any] = []

    async def under_way() -> None:
        seen.extend(await _rows(real_dm))
        if ending == "stopped":
            cog._stops[
                (999, ROUTE)
            ].set()  # what the Stop button does  # pyright: ignore[reportPrivateUsage]
        elif ending == "refused":
            await _revoke(real_dm)
        elif ending == "failed":
            raise RuntimeError("the model is gone")

    real_dm.provider.on_stream = under_way
    msg = _typed("a question", 101)
    async with hang_limit("the DM turn"):
        if ending == "failed":
            with pytest.raises(RuntimeError):
                await cog.on_message(msg)
        else:
            await cog.on_message(msg)

    (before, *_) = seen
    scope = (await active(real_dm)).scope_id
    assert (before.thread_id, before.channel_id, before.owner_key) == (scope, str(ROUTE), owner)
    assert (before.status, before.message_id) == ("prepared", None), "written before any card"
    cog.bot._track_live_turn_card.assert_called_once_with(before.id)  # pyright: ignore[reportPrivateUsage]
    (after,) = await _rows(real_dm)
    assert after.status == "retired", "the reply is over, whichever way"
    if ending == "answered":
        assert after.message_id == "888", "its card is the one that was posted"


async def _posted_card(real_dm: Any, owner: int) -> tuple[Any, Any, Any]:
    """A reply whose card is on screen when the process dies: its row, DM and card message."""
    cog = real_dm.cog
    cog.bot.runtime.owner_key = owner
    await cog.on_message(_typed("hello", 100))
    conversation = await active(real_dm)
    msg = _typed("a question", 101)
    admission = SimpleNamespace(
        grant=private_reply(conversation).grant,
        backend_revision=None,
        agent=SimpleNamespace(name="daimon", model=SimpleNamespace(id="claude-test")),
        shown=lambda *_args, **_kwargs: False,
        display_name=lambda fallback: fallback,
        answer_message_cap=5,
        is_admin=False,
        budget_channel_id=None,
    )
    build = cog._turn_card(msg, conversation, [], [])  # pyright: ignore[reportPrivateUsage]
    card = await build(admission, asyncio.Event())
    await card.post_initial()
    view = msg.channel.send.await_args.kwargs["view"]
    channel = MagicMock(spec=discord.DMChannel)
    channel.id = ROUTE
    payload = {
        "id": "888",
        "type": 0,
        "content": "",
        "flags": 1 << 15,
        "channel_id": str(ROUTE),
        "author": {"id": "123", "username": "Daimon", "discriminator": "0"},
        "components": view.to_components(),
    }
    shown = discord.Message(state=MagicMock(), channel=channel, data=payload)  # type: ignore[arg-type]
    channel.fetch_message = AsyncMock(return_value=shown)

    async def history(**_kwargs: object) -> Any:
        yield shown

    channel.history = history
    row = next(r for r in await _rows(real_dm) if r.id == card.turn_id)
    return row, channel, shown


def _restarted(real_dm: Any, channel: Any, others: dict[int, Exception] | None = None) -> Any:
    """The next process, whose Discord has `channel` and fails the `others` as given."""
    settings = MagicMock()
    settings.mcp = McpSettings()
    settings.discord = MagicMock()
    settings.discord.max_concurrent_turns_per_tenant = 3
    settings.discord.thread_open_notice_after_s = 3.0
    settings.discord.turn_card_unrecoverable_after_s = 86400
    settings.discord.turn_card_unrecoverable_after_attempts = 3
    runtime = DiscordRuntime(
        settings=settings,
        anthropic=AsyncMock(max_retries=8),
        sessionmaker=real_dm.factory,
        notebook_rate_limiter=RateLimiter(max_requests=999),
        billing_config=None,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        turn_deps=deps_for(),
    )
    bot = DaimonBot(runtime=runtime, intents=discord.Intents.default())
    bot._orphan_recovery_armed = True  # pyright: ignore[reportPrivateUsage]
    bot.wait_until_ready = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
    bot.get_channel = MagicMock(return_value=None)  # pyright: ignore[reportAttributeAccessIssue]

    async def fetch(channel_id: int) -> Any:
        if channel_id in (others or {}):
            raise (others or {})[channel_id]
        return channel

    bot.fetch_channel = AsyncMock(side_effect=fetch)  # pyright: ignore[reportAttributeAccessIssue]
    return bot


async def _finish(bot: Any) -> None:
    if bot._boot_card_recovery_task is not None:  # pyright: ignore[reportPrivateUsage]
        await bot._boot_card_recovery_task  # pyright: ignore[reportPrivateUsage]
    for task in list(bot._bg_tasks):  # pyright: ignore[reportPrivateUsage]
        task.cancel()


async def test_a_reply_killed_after_its_card_showed_is_closed_by_the_next_start(
    real_dm: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    row, channel, shown = await _posted_card(real_dm, owner=randbits(30))
    assert (row.status, row.message_id) == ("posted", "888")
    edits: list[dict[str, Any]] = []

    async def edit(_message: object, **kwargs: Any) -> None:
        edits.append(kwargs)

    monkeypatch.setattr(discord.Message, "edit", edit)
    bot = _restarted(real_dm, channel)

    await bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]
    await _finish(bot)

    bot.fetch_channel.assert_awaited_once_with(ROUTE)
    (closed,) = edits
    assert component_text(closed["view"].to_components())[0] == (
        f"### {TURN_RESTARTED_TITLE}\n{DM_RESTARTED_TEXT}"
    ), "a direct message has no mention to try again with"
    async with real_dm.factory() as session:
        assert await list_recoverable_turn_card_intents(session, platform="discord") == []


async def test_a_reply_killed_before_its_card_showed_is_retired_by_the_next_start(
    real_dm: Any,
) -> None:
    running = _Running(real_dm)
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        tasks.create_task(real_dm.cog.on_message(_typed("a question", 101)))
        await running.started.wait()  # the row is there, the card is not
        (row,) = await _rows(real_dm)
        assert (row.status, row.message_id) == ("prepared", None)
        intent = await _intent(real_dm, row.id)
        channel = dm_channel(ROUTE)

        async def nothing(**_kwargs: object) -> Any:
            return
            yield

        channel.history = nothing
        now, ticks = [intent.created_at + timedelta(minutes=1)], [0.0]

        async def sleep(seconds: float) -> None:
            now[0] += timedelta(seconds=seconds)
            ticks[0] += seconds

        await reconcile_turn_card_intent(
            real_dm.factory,
            intent=intent,
            thread=channel,
            sleep=sleep,
            now=lambda: now[0],
            monotonic=lambda: ticks[0],
        )
        assert (await _intent(real_dm, row.id)).status == "retired", "no card: nothing to repair"
        running.finish.set()


async def _intent(real_dm: Any, intent_id: uuid.UUID) -> Any:
    async with real_dm.factory() as session:
        return await get_turn_card_intent(session, id=intent_id)


async def test_a_reply_that_is_still_running_is_left_alone(
    real_dm: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    owner = randbits(30)
    row, channel, _shown = await _posted_card(real_dm, owner=owner)
    edits: list[object] = []

    async def edit(_message: object, **kwargs: Any) -> None:
        edits.append(kwargs)

    monkeypatch.setattr(discord.Message, "edit", edit)
    bot = _restarted(real_dm, channel)
    async with real_dm.factory() as holder:
        await holder.execute(text("SELECT pg_advisory_lock(:key)"), {"key": owner})
        try:
            await bot._recover_stopped_worker_cards()  # pyright: ignore[reportPrivateUsage]
            bot.fetch_channel.assert_not_awaited()
            assert edits == [], "its process is alive: its card is its own"
        finally:
            await holder.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": owner})
    await bot._recover_stopped_worker_cards()  # pyright: ignore[reportPrivateUsage]
    assert len(edits) == 1, "the process is gone: the card is closed"
    assert (await _intent(real_dm, row.id)).status == "retired"


async def test_a_dm_the_bot_can_no_longer_open_does_not_block_the_others(
    real_dm: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    row, channel, _shown = await _posted_card(real_dm, owner=randbits(30))
    async with real_dm.factory.begin() as session:
        lost = await create_turn_card_intent(
            session,
            tenant_id=real_dm.tenants[0].id,
            platform="discord",
            thread_id=f"dm:{uuid.uuid4()}",
            channel_id="556",
            turn_token=uuid.uuid4(),
        )
        await session.execute(
            text("UPDATE turn_card_intents SET created_at = :at WHERE id = :id"),
            {"at": datetime.now(UTC) - timedelta(days=3), "id": lost.id},
        )
    edits: list[object] = []

    async def edit(_message: object, **kwargs: Any) -> None:
        edits.append(kwargs)

    monkeypatch.setattr(discord.Message, "edit", edit)
    closed = discord.Forbidden(MagicMock(status=403), "Missing Access")
    bot = _restarted(real_dm, channel, {556: closed})

    await bot._retire_orphaned_turns()  # pyright: ignore[reportPrivateUsage]
    await _finish(bot)

    assert len(edits) == 1 and (await _intent(real_dm, row.id)).status == "retired"
    assert (await _intent(real_dm, lost.id)).status == "unrecoverable", "and it is given up on"
