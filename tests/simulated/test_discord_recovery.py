"""A process dies with a mention it had taken, and the next one answers it or says so.

Everything of the bot is real, from the gateway event through admission and the turn to the
start of the next process. Only Discord and the provider are simulated.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import discord
import pytest
from daimon.adapters.discord import message_lifecycle
from daimon.core.config import DiscordSettings
from daimon.core.process_owner import OwnerHeartbeat
from daimon.core.turn.notices import FAILED_NOTICE
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from daimon.testing.message_processes import LONG_DEAD_S, new_owner_key, register_process
from daimon.testing.sim.script import Turn
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from .discord import BOT, CHANNEL, Discord, answer_of
from .world import World, world


class _Recording(Discord):
    """Processes that record their messages, one after the other, in the same server."""

    def __init__(self, sim: World) -> None:
        super().__init__(sim)
        self._next_id = discord.utils.time_snowflake(discord.utils.utcnow())
        self.opening = asyncio.Event()
        self._open_thread = self.http.start_thread_with_message
        self.http.bulk_upsert_guild_commands = self._no_commands  # type: ignore[attr-defined]
        self.http.bulk_upsert_global_commands = self._no_commands  # type: ignore[attr-defined]

    async def _no_commands(self, *_: Any, **__: Any) -> list[Any]:
        return []

    async def start(self) -> None:
        """Start a process that records, as the worker's entry point builds it."""
        self._outside = asyncio.all_tasks()
        self.key = new_owner_key()
        self.heartbeat = OwnerHeartbeat(confirmed_at=time.monotonic())
        self.process = {
            "message_mode": "writer",
            "owner_key": self.key,
            "heartbeat": self.heartbeat,
        }
        async with self.world.sessions.begin() as session:
            await register_process(session, platform="discord", mode="writer", owner_key=self.key)
        self._boot()
        self.bot._connection.application_id = BOT  # pyright: ignore[reportPrivateUsage]
        self.bot.tree._http = self.http  # type: ignore[assignment]  # pyright: ignore[reportPrivateUsage]
        await self._connect()

    def discord_hangs_at_the_thread(self) -> None:
        async def never(*_: Any, **__: Any) -> Any:
            self.opening.set()
            await asyncio.Event().wait()

        self.http.start_thread_with_message = never  # type: ignore[method-assign]

    async def die(self) -> None:
        """No stop: for the database and for itself this process was silent for too long."""
        self.heartbeat.confirmed_at = time.monotonic() - LONG_DEAD_S
        async with self.world.sessions.begin() as session:
            await session.execute(
                text(
                    "UPDATE message_workers SET last_seen_at = clock_timestamp()"
                    " - make_interval(secs => :silent) WHERE owner_key = :key"
                ),
                {"silent": LONG_DEAD_S, "key": self.key},
            )
        await self._end_tasks()
        await self.world.restart()
        self.http.start_thread_with_message = self._open_thread  # type: ignore[method-assign]

    async def _end_tasks(self) -> None:
        async with hang_limit("the process that is gone"):
            # A cancelled turn can start one more task, to record that it failed.
            while left := asyncio.all_tasks() - self._outside - {asyncio.current_task()}:
                for task in left:
                    task.cancel()
                await asyncio.gather(*left, return_exceptions=True)

    async def ending(self, message_id: int) -> tuple[Any, ...] | None:
        async with self.world.sessions() as session:
            found = await session.execute(
                text(
                    "SELECT handled, ending, owner_key = :me FROM discord_message_admissions"
                    " WHERE message_id = :id"
                ),
                {"me": self.key, "id": str(message_id)},
            )
            row = found.one_or_none()
        return None if row is None else tuple(row)


@pytest.mark.parametrize("replay_minutes", [0, 15])
async def test_a_mention_whose_process_died_is_answered_or_its_sender_is_told(
    db_preflight: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    replay_minutes: int,
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    settings = DiscordSettings(
        bot_token=SecretStr("sim"),
        thread_open_notice_after_s=0,
        startup_replay_minutes=replay_minutes,
    )
    async with world(sessions, discord=settings) as sim:
        d = _Recording(sim)
        await d.install()
        await d.bot.close()

        await d.start()
        d.discord_hangs_at_the_thread()
        before = len(d.http.posts)
        asked = d.send("find the launch notes")
        async with hang_limit("the first process's turn"):
            await d.opening.wait()
        assert await d.ending(asked) == (False, None, True), "taken, and nobody was answered"
        await d.die()
        assert d.texts(before) == [] and await d.ending(asked) == (False, None, True)

        if replay_minutes:
            sim.script.add(Turn("Found the launch notes."))
        await d.start()
        wanted = "card" if replay_minutes else "failed"

        async def is_over() -> bool:
            row, running = await d.ending(asked), d.bot._running_turn_tasks()  # pyright: ignore[reportPrivateUsage]
            return row is not None and row[0] and bool(d.texts(before)) and not running

        with monkeypatch.context() as patch:
            patch.setattr(message_lifecycle, "PASS_INTERVAL_S", 0.05)
            async with hang_limit("the next process's start"):
                await d.bot.on_ready()
            assert await eventually(is_over), f"{await d.ending(asked)} {d.texts(before)}"
        where = int(d.http.posts[-1].message.channel_id)
        if replay_minutes:
            assert "Found the launch notes." in answer_of(d.texts(before))
            assert where == asked, "in the thread of the mention"
        else:
            assert d.texts(before) == [FAILED_NOTICE] and where == CHANNEL
        assert await d.ending(asked) == (True, wanted, True), "the next process has it"
        assert not d.bot.errors
        sim.network.assert_clean()
        await d.bot.close()
        await d._end_tasks()  # pyright: ignore[reportPrivateUsage]
