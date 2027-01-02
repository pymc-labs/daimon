"""Where a notice about a recorded message may go, and what is looked at right before it."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import discord
import pytest
from daimon.adapters.discord import message_lifecycle
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.message_lifecycle import key_of
from daimon.core.stores.message_endings import Owed
from daimon.core.turn.notices import FAILED_NOTICE
from daimon.testing.hang_limit import hang_limit
from daimon.testing.message_processes import LONG_DEAD_S
from sqlalchemy.ext.asyncio import AsyncEngine

from .recorded_room import TENANT, Turn, open_room, refused

ARCHIVED = 50083


def _owed(message: Any, **changes: Any) -> Owed:
    row: dict[str, Any] = {
        "key": key_of(message),
        "owner_key": 5,
        "waiting": False,
        "ending": "failed",
        "marked": None,
        "mine": True,
        "created_at": discord.utils.snowflake_time(message.id),
        "seen_at": datetime.now(UTC),
        "window_closed": False,
        "owner_writer": True,
        "body": None,
        "decided_at": None,
        "extra": {"channel_id": str(message.channel.id)},
    }
    return Owed(**{**row, **changes})


async def test_where_a_notice_may_be_posted(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread, voice = room.thread(), MagicMock(spec=discord.VoiceChannel)
        voice.id, voice.guild, voice.category_id = 31, room.guild, None
        elsewhere, forum = MagicMock(spec=discord.TextChannel), MagicMock(spec=discord.ForumChannel)
        elsewhere.guild, forum.guild = SimpleNamespace(id=1), room.guild

        async def may(place: object, message_id: str = "77") -> str:
            return await room.bot._may_send(TENANT, place, message_id)  # pyright: ignore[reportPrivateUsage]

        assert await may(room.channel) == "yes"
        assert await may(thread) == "yes"
        assert await may(voice) == "yes", "the text chat of a voice channel"
        assert await may(forum) == "no", "takes no messages"
        assert await may(elsewhere) == "no", "another server's"

        await room.protect(thread.id, 77)
        assert await may(thread) == "no"
        assert await may(room.channel) == "no", "a thread on the message would be protected"
        assert await may(room.channel, "78") == "yes"

        await room.protect(categories=(900,))
        assert await may(room.channel) == "yes"
        room.channel.category_id = 900
        assert await may(room.channel) == "no" and await may(thread) == "no"
        thread.parent = None
        room.guild.fetch_channel.side_effect = refused(50001, 403)
        assert await may(thread) == "unknown", "its category cannot be read"
        room.guild.fetch_channel.side_effect = None
        room.guild.fetch_channel.return_value = room.channel
        assert await may(thread) == "no"

        room.bot._thread_stops.signal(thread.id, reason="closed", code=50083, phase="event")  # pyright: ignore[reportPrivateUsage]
        assert await may(thread) == "no"
        room.bot._connection._guilds.clear()  # pyright: ignore[reportPrivateUsage]
        assert await may(room.channel) == "unknown", "the server is not loaded"


async def test_a_notice_that_finds_its_thread_archived_looks_again_before_the_second_send(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        messages = room.bot._messages  # pyright: ignore[reportPrivateUsage]
        for meanwhile, answer, sends in (
            ("nothing", True, 2),
            ("protected", False, 1),
            ("deleted", True, 1),
            ("lost", False, 1),
        ):
            await room.protect()
            thread = room.thread()
            message = room.message(where=thread)
            ok = SimpleNamespace(id=1)
            thread.send.side_effect = [refused(ARCHIVED), ok]

            async def reopened(
                *, meanwhile: str = meanwhile, thread: Any = thread, archived: bool
            ) -> None:
                assert archived is False
                if meanwhile == "protected":
                    await room.protect(thread.id)
                elif meanwhile == "deleted":
                    room.bot._thread_stops.signal(  # pyright: ignore[reportPrivateUsage]
                        thread.id, reason="gone", code=10003, phase="event"
                    )
                elif meanwhile == "lost":
                    room.heartbeat.lost.set()

            thread.edit.side_effect = reopened
            told = await messages.say(thread, message, notice_card("words"), reply=True)
            assert (told, thread.send.await_count, thread.edit.await_count) == (answer, sends, 1), (
                meanwhile
            )


async def test_a_notice_points_at_the_message_and_pings_nobody(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        voice = MagicMock(spec=discord.VoiceChannel)
        voice.id, voice.guild, voice.category_id = 31, room.guild, None
        voice.send = room.thread().send
        for place in (room.channel, room.thread(), voice):
            room.channels[place.id] = place
            message = room.message(where=place)
            assert await room.bot._messages.tell(_owed(message), "failed") is True  # pyright: ignore[reportPrivateUsage]
            place.send.assert_awaited_once()
            given = place.send.await_args.kwargs
            reference = given["reference"]
            assert (reference.message_id, reference.channel_id) == (message.id, place.id)
            assert reference.fail_if_not_exists is False
            pings = given["allowed_mentions"]
            assert pings.to_dict() == {"parse": []} and pings.replied_user is False
            assert room.told(place) == [FAILED_NOTICE]


@pytest.mark.parametrize("change", ["protected", "lost", "cut off", "thread gone"])
async def test_nothing_is_told_when_the_last_look_says_no(
    db_committing_engine: AsyncEngine, db_clean: None, change: str
) -> None:
    """The change comes while the notice still looks at the rules."""
    async with open_room(db_committing_engine) as room:
        message = room.message()
        messages = room.bot._messages  # pyright: ignore[reportPrivateUsage]
        permission = messages._permission  # pyright: ignore[reportPrivateUsage]

        async def look(*args: Any) -> Any:
            if change == "protected":
                await room.protect(room.channel.id)
            answer = await permission(*args)
            if change == "lost":
                assert room.heartbeat.confirmed_at is not None
                room.heartbeat.confirmed_at -= LONG_DEAD_S
            elif change == "cut off":
                await messages.message_pass.close(within_s=0.0)
            elif change == "thread gone":
                room.bot._thread_stops.signal(  # pyright: ignore[reportPrivateUsage]
                    message.id, reason="gone", code=10003, phase="event"
                )
            return answer

        messages._permission = look  # pyright: ignore[reportPrivateUsage]
        assert await messages.tell(_owed(message), "failed") is False
        assert room.told() == []


async def test_a_thread_of_the_message_that_is_gone_closes_it_in_silence(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message()
        await room.left_by("writer", message, silent_for_s=LONG_DEAD_S)
        room.bot._thread_stops.signal(message.id, reason="gone", code=10003, phase="event")  # pyright: ignore[reportPrivateUsage]
        await room.pass_once()
        assert room.told() == [] and await room.row(message) == (True, "refused", True, True)


async def test_what_discord_never_answers_ends_by_itself(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message()
        messages = room.bot._messages  # pyright: ignore[reportPrivateUsage]

        async def hangs(*_: object, **__: object) -> None:
            await asyncio.Event().wait()

        room.channel.send.side_effect = hangs
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(message_lifecycle, "SAY_S", 0.05)
            said = await messages.say(room.channel, message, notice_card("words"))
            told = await messages.tell(_owed(message), "failed")
            messages._channel_of = hangs  # pyright: ignore[reportPrivateUsage]
            allowed = await messages.may_post(_owed(message))
        assert (said, told, allowed) == (False, False, "unknown")
        assert await messages.ask(_owed(message)) == "undecided"
        assert not room.holds(message)


async def test_a_lost_process_never_says_that_a_message_may_be_closed(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """ "no" ends a message for good, and it may be another process's by now."""
    async with open_room(db_committing_engine) as room:
        message = room.message()
        await room.protect(room.channel.id)
        messages = room.bot._messages  # pyright: ignore[reportPrivateUsage]
        assert await messages.may_post(_owed(message)) == "no"
        permission = messages._permission  # pyright: ignore[reportPrivateUsage]

        async def look(*args: Any) -> Any:
            answer = await permission(*args)
            room.heartbeat.lost.set()
            return answer

        messages._permission = look  # pyright: ignore[reportPrivateUsage]
        assert await messages.may_post(_owed(message)) == "unknown", "lost during the look"
        room.bot._thread_stops.signal(message.id, reason="gone", code=10003, phase="event")  # pyright: ignore[reportPrivateUsage]
        assert await messages.may_post(_owed(message)) == "unknown", "lost before it"
        assert await messages.say(room.channel, message, notice_card("words")) is False


async def test_a_lost_process_does_not_believe_that_a_channel_is_gone(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message(where=room.thread())
        messages = room.bot._messages  # pyright: ignore[reportPrivateUsage]
        del room.channels[message.channel.id]
        assert await messages.may_post(_owed(message)) == "no"
        find = messages._channel_of  # pyright: ignore[reportPrivateUsage]

        async def slow_find(channel_id: int) -> object:
            room.heartbeat.lost.set()
            return await find(channel_id)

        messages._channel_of = slow_find  # pyright: ignore[reportPrivateUsage]
        assert await messages.may_post(_owed(message)) == "unknown"


@pytest.mark.parametrize(
    ("code", "status", "stopped"),
    [(ARCHIVED, 400, None), (10003, 404, "gone")],
    ids=["closed", "gone"],
)
async def test_a_late_answer_about_a_closed_thread_does_not_stop_its_next_turn(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    code: int,
    status: int,
    stopped: str | None,
) -> None:
    async with open_room(db_committing_engine) as room:
        thread, stops = room.thread(), room.bot._thread_stops  # pyright: ignore[reportPrivateUsage]
        message, cancel = room.message(where=thread), asyncio.Event()
        stops.claim(thread.id)

        async def answered_late(**_: object) -> None:
            stops.release(thread.id)
            stops.claim(thread.id)
            stops.watch(thread.id, cancel)
            raise refused(code, status)

        thread.send.side_effect = refused(ARCHIVED)
        thread.edit.side_effect = answered_late
        said = await room.bot._messages.say(thread, message, notice_card("words"))  # pyright: ignore[reportPrivateUsage]
        found = stops.get(thread.id)
        assert (None if found is None else found.reason) == stopped
        assert cancel.is_set() is said is (stopped == "gone")


@pytest.mark.parametrize("mode", ["writer", "reader"])
@pytest.mark.parametrize(
    ("code", "status", "stopped"),
    [(ARCHIVED, 400, None), (10003, 404, "gone")],
    ids=["closed", "gone"],
)
async def test_a_late_answer_does_not_stop_the_reply_that_came_from_the_threads_queue(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    mode: str,
    code: int,
    status: int,
    stopped: str | None,
) -> None:
    """A dead writer's notice is sent while one reply runs, and fails during the next one. Both
    run under one claim of the thread."""
    async with open_room(db_committing_engine, mode=mode) as room:
        thread, stops = room.thread(), room.bot._thread_stops  # pyright: ignore[reportPrivateUsage]
        owed, first, second = (room.message(where=thread) for _ in range(3))
        await room.left_by("writer", owed, silent_for_s=LONG_DEAD_S)
        running, next_runs, answered = asyncio.Event(), asyncio.Event(), asyncio.Event()
        reopening, cancel = asyncio.Event(), asyncio.Event()

        async def post() -> int:
            return 1  # the thread refuses only the notice

        async def script(turn: Turn) -> None:
            if turn.hand is not None:
                await turn.card(post=post)
            if turn.message is first:
                running.set()
                await reopening.wait()
            else:
                stops.watch(thread.id, cancel)
                next_runs.set()
                await answered.wait()

        async def answered_late(**_: object) -> None:
            reopening.set()
            await next_runs.wait()
            raise refused(code, status)

        room.script = script
        turns = asyncio.create_task(room.bot.on_message(first))
        async with hang_limit("the thread's turns"):
            await running.wait()
            await room.bot.on_message(second)
            claim = stops.generation(thread.id)
            thread.send.side_effect = refused(ARCHIVED)
            thread.edit.side_effect = answered_late
            await room.pass_once()
            assert stops.generation(thread.id) == claim, "the same claim of the thread"
            found = stops.get(thread.id)
            assert (None if found is None else found.reason) == stopped
            assert cancel.is_set() is (stopped == "gone")
            answered.set()
            await turns
        assert [turn.message for turn in room.turns] == [first, second]
        await room.settle()


async def test_rows_of_servers_this_process_does_not_serve_are_left_alone(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message()
        await room.left_by("writer", message, silent_for_s=LONG_DEAD_S)
        guilds = room.bot._connection._guilds  # pyright: ignore[reportPrivateUsage]
        guild = guilds.pop(room.guild.id)
        await room.pass_once()
        assert await room.row(message) == (False, None, False, False)
        seen = "SELECT pass_seen_at IS NULL FROM discord_message_admissions"
        assert await room.sql(seen) is True, "not even looked at"
        guilds[room.guild.id] = guild
        await room.pass_once()
        assert room.told() == [FAILED_NOTICE]
        assert await room.row(message) == (True, "failed", True, True)


async def test_two_rounds_at_once_tell_a_dead_writers_message_once(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with (
        open_room(db_committing_engine) as writer,
        open_room(db_committing_engine, mode="reader") as reader,
    ):
        message = writer.message()
        await writer.left_by("writer", message, silent_for_s=LONG_DEAD_S)
        await asyncio.gather(writer.pass_once(), reader.pass_once())
        assert sorted([*writer.told(), *reader.told()]) == [FAILED_NOTICE]
        row = await writer.row(message)
        assert row is not None and row[:3] == (True, "failed", True)
