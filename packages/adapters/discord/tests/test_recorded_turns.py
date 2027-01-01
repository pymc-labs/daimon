"""Recorded messages that run: follow-ups, offers, opening mentions, and every failed hand-over."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord import bot as discord_bot
from daimon.adapters.discord.bot import (
    THREAD_OPEN_FAILED_NOTICE,
    _Marker,  # pyright: ignore[reportPrivateUsage]
    _ParticipationBatch,  # pyright: ignore[reportPrivateUsage]
    _ThreadOpenFailed,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.media.video import MediaBlockParam
from daimon.core.turn import steering
from daimon.core.turn.notices import FAILED_NOTICE, UNSURE_NOTICE
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

from .recorded_room import ALICE, BOB, TENANT, Room, Turn, open_room, refused

CARD = (True, "card", False, True)
TOLD = (True, "failed", True, True)
WAITS = (False, None, False, True)
DECIDE = "UPDATE discord_message_admissions SET"


class Busy:
    """A thread whose first turn runs until `go_on`; the later ones just work."""

    def __init__(self, room: Room, thread: Any) -> None:
        self.room, self.thread = room, thread
        self.running, self.go_on = asyncio.Event(), asyncio.Event()
        self.first = room.message("<@999> first", where=thread)
        room.script = self._script
        self.task: asyncio.Task[None] | None = None

    async def _script(self, turn: Turn) -> None:
        if len(self.room.turns) > 1:
            await self.later(turn)
            return
        await self.begins(turn)
        self.running.set()
        await self.go_on.wait()
        await self.ends(turn)

    async def begins(self, turn: Turn) -> None:
        await turn.card()

    async def ends(self, turn: Turn) -> None:
        pass

    async def later(self, turn: Turn) -> None:
        await turn.card()

    async def __aenter__(self) -> Busy:
        self.task = asyncio.create_task(self.room.bot.on_message(self.first))
        async with hang_limit("the first turn"):
            await self.running.wait()
        return self

    async def __aexit__(self, *_: object) -> None:
        self.go_on.set()
        assert self.task is not None
        async with hang_limit("the thread's turns"):
            await asyncio.gather(self.task, return_exceptions=True)
        await self.room.settle()

    def sent(self) -> list[str]:
        return self.room.told(self.thread)


def _texts(room: Room) -> list[str]:
    return [turn.text.replace("<@999> ", "") for turn in room.turns]


def _reactions(message: Any) -> tuple[list[str], list[str]]:
    added = [call.args[0] for call in message.add_reaction.await_args_list]
    return added, [call.args[0] for call in message.remove_reaction.await_args_list]


# --- Follow-ups ---


async def test_follow_ups_run_as_one_turn_for_each_person_and_each_yes(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        said = [("one", ALICE), ("two", ALICE), ("three", BOB), ("yes", ALICE)]
        waiting = [room.message(words, where=thread, author=who) for words, who in said]
        async with Busy(room, thread):
            for message in waiting:
                await room.bot.on_message(message)
            assert [await room.row(m) for m in waiting] == [WAITS] * 4
        assert _texts(room) == ["first", "one\n\ntwo", "yes", "three"]
        assert [await room.row(m) for m in waiting] == [CARD] * 4
        assert [_reactions(m) for m in waiting] == [(["⌛"], ["⌛"])] * 4
        assert room.told(thread) == ["card"] * 4


async def test_the_follow_ups_of_a_turn_that_fails_still_run(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        busy, follow_up = Busy(room, thread), room.message("next", where=thread)

        async def breaks(_turn: Turn) -> None:
            raise RuntimeError("the turn broke")

        busy.begins = _nothing
        busy.ends = breaks
        async with busy:
            await room.bot.on_message(follow_up)
        assert await room.row(busy.first) == TOLD
        assert await room.row(follow_up) == CARD
        assert len(busy.sent()) == 2 and busy.sent()[1] == "card"


async def _nothing(_turn: Turn) -> None:
    return None


async def test_a_drain_that_is_cancelled_tells_every_waiting_sender_once(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        waiting = [room.message(words, where=thread) for words in ("one", "two")]
        async with Busy(room, thread) as busy:
            for message in waiting:
                await room.bot.on_message(message)
            assert busy.task is not None
            busy.task.cancel()
        assert [await room.row(m) for m in waiting] == [TOLD, TOLD]
        assert await room.row(busy.first) == CARD, "its card recovery is the next start's"
        assert busy.sent() == ["card", FAILED_NOTICE, FAILED_NOTICE]
        assert [_reactions(m)[1] for m in waiting] == [["⌛"], ["⌛"]]
        await room.pass_once()
        assert len(busy.sent()) == 3


async def test_nothing_is_posted_about_messages_of_a_deleted_thread(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        waiting = [room.message(words, where=thread) for words in ("one", "two")]
        async with Busy(room, thread) as busy:
            for message in waiting:
                await room.bot.on_message(message)
            room.bot._thread_stops.signal(thread.id, reason="gone", code=10003, phase="event")  # pyright: ignore[reportPrivateUsage]
        assert [await room.row(m) for m in waiting] == [(True, "refused", True, True)] * 2
        assert busy.sent() == ["card"] and room.told() == []
        assert [_reactions(m)[1] for m in waiting] == [[], []], "a reaction there fails too"
        assert len(room.turns) == 1


async def test_an_archive_lets_its_follow_ups_in_again_in_their_order(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """The second one's task is cancelled while the first still waits for its claim."""
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        archiving, go_on = asyncio.Event(), asyncio.Event()

        async def edit(**_: object) -> None:
            archiving.set()
            await go_on.wait()

        thread.edit.side_effect = edit
        waiting = [room.message(words, where=thread, author=ALICE + n) for n, words in _named()]
        task = asyncio.create_task(room.bot._archive_when_idle(thread))  # pyright: ignore[reportPrivateUsage]
        async with hang_limit("the archive"):
            await archiving.wait()
            for message in waiting:
                await room.bot.on_message(message)
            before = set(room.bot._intake)  # pyright: ignore[reportPrivateUsage]
            async with room.row_locked(waiting[0]):
                go_on.set()
                await task
                again = [t for t in room.bot._intake if t not in before]  # pyright: ignore[reportPrivateUsage]
                assert len(again) == 3
                await room.waits_for_a_lock()
                placing = list(room.bot._placing)  # pyright: ignore[reportPrivateUsage]
                assert placing == [id(m) for m in waiting]
                cast(list[asyncio.Task[Any]], sorted(again, key=lambda t: t.get_name()))[1].cancel()
        await room.settle()
        assert _texts(room) == ["one", "three"]
        assert await room.row(waiting[1]) == WAITS and not room.holds(waiting[1])
        assert _reactions(waiting[1])[1] == ["⌛"]
        await room.pass_once()
        assert room.told(thread) == ["card", "card", FAILED_NOTICE]


def _named() -> list[tuple[int, str]]:
    return list(enumerate(("one", "two", "three")))


# --- Offers to the running reply ---


class Listening(Busy):
    """Its first reply can take follow-ups, and answers each offer with `status`."""

    status: str = "processed"
    profile: str = "default"  # It can take files.

    def __init__(self, room: Room, thread: Any) -> None:
        super().__init__(room, thread)
        self.offered: list[str] = []
        self.media: list[Sequence[MediaBlockParam]] = []
        self.card_is_up = True

    async def begins(self, turn: Turn) -> None:
        self.room.bot._processing.set_responder(self.thread.id, "daimon")  # pyright: ignore[reportPrivateUsage]
        reply = steering.bind(str(ALICE), "session")
        assert reply is not None

        async def steer(text: str, _key: str, media: Sequence[MediaBlockParam]) -> str:
            self.offered.append(text)
            self.media.append(media)
            return self.status

        async def end() -> None:
            return None

        reply.open("session", steer, end, reports_inputs=True)
        reply.profile = self.profile
        if self.card_is_up:
            await turn.card()


async def _agent_is(room: Room, name: str) -> None:
    """The agent the server's channels use."""
    from daimon.core.scope import DeploymentDefault

    runtime: Any = room.bot.runtime
    object.__setattr__(runtime, "deployment_default", DeploymentDefault(agent_name=name))


@pytest.mark.parametrize("agent", ["daimon", "other"])
@pytest.mark.parametrize("card_is_up", [True, False])
async def test_a_follow_up_joins_only_the_reply_of_its_own_agent_with_its_card_up(
    db_committing_engine: AsyncEngine, db_clean: None, agent: str, card_is_up: bool
) -> None:
    async with open_room(db_committing_engine) as room:
        await _agent_is(room, agent)
        thread = room.thread()
        busy, more = Listening(room, thread), room.message("more", where=thread)
        busy.card_is_up = card_is_up
        if not card_is_up:
            busy.ends = _card
        async with busy:
            await room.bot.on_message(more)
            joined = agent == "daimon" and card_is_up
            assert len(busy.offered) == (1 if joined else 0)
        assert await room.row(more) == ((True, "taken", False, True) if joined else CARD)
        assert len(room.turns) == (1 if joined else 2)
        assert _reactions(more) == ((["👀"], ["👀"]) if joined else (["⌛"], ["⌛"]))


@pytest.mark.parametrize(
    ("when", "what", "row"),
    [
        ("looking", "fails", CARD),
        ("looking", "lost", WAITS),
        ("looking", "stops", TOLD),
        ("loading", "nothing", (True, "taken", False, True)),
        ("loading", "fails", CARD),
        ("loading", "lost", WAITS),
        ("loading", "stops", TOLD),
    ],
)
async def test_a_follow_up_is_not_offered_once_the_process_may_not_act(
    db_committing_engine: AsyncEngine, db_clean: None, when: str, what: str, row: object
) -> None:
    """It changes while the bot reads which agent answers here, or the message's files."""
    async with open_room(db_committing_engine) as room:
        await _agent_is(room, "daimon")
        thread = room.thread()
        busy, more = Listening(room, thread), room.message("more", where=thread)
        queue = room.bot._messages.queue  # pyright: ignore[reportPrivateUsage]
        assert queue is not None
        offer = queue.offer_for_answer

        def changes(now: str) -> None:
            if now != when:
                return
            if what == "fails":
                raise RuntimeError("no answer")
            if what == "lost":
                room.heartbeat.lost.set()
            elif what == "stops":
                room.bot._messages.stop()  # pyright: ignore[reportPrivateUsage]

        async def offers(*args: Any, answer: Any, load: Any) -> str:
            async def looks() -> str | None:
                found = await answer()
                changes("looking")
                return found

            async def loads() -> steering.Attached:
                changes("loading")
                return steering.Attached("more")

            return await offer(*args, answer=looks, load=loads if when == "loading" else load)

        queue.offer_for_answer = offers  # type: ignore[method-assign]
        async with busy:
            await room.bot.on_message(more)
            assert busy.offered == (["more"] if what == "nothing" else [])
        assert await room.row(more) == row
        assert len(room.turns) == (2 if row == CARD else 1)
        if row not in (CARD, (True, "taken", False, True)):
            assert _reactions(more) == ([], []), "it would promise a turn"
        assert busy.sent() == ["card"] + {CARD: ["card"], TOLD: [FAILED_NOTICE]}.get(row, [])


async def test_files_that_never_load_hold_up_neither_the_offer_nor_the_thread(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        await _agent_is(room, "daimon")
        thread = room.thread()
        busy, more = Listening(room, thread), room.message("more", where=thread)
        file = MagicMock(spec=discord.Attachment)
        file.filename, file.content_type, file.size = "a.png", "image/png", 10
        file.read = AsyncMock(side_effect=asyncio.Event().wait)
        more.attachments = [file]
        async with busy:
            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(discord_bot, "_OFFER_FILES_S", 0.05)
                async with hang_limit("the offer"):
                    await room.bot.on_message(more)
            file.read.assert_awaited()
            assert busy.offered == [] and _reactions(more) == (["⌛"], [])
        assert await room.row(more) == CARD and len(room.turns) == 2


async def test_the_limit_of_an_offers_files_covers_the_bytes_read_one_by_one(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """An agent with a workspace gets the files themselves, which are read after the offer's
    text is made. Both files together have the one limit, and a late one is a link."""
    async with open_room(db_committing_engine) as room:
        await _agent_is(room, "daimon")
        thread = room.thread()
        busy, more = Listening(room, thread), room.message("more", where=thread)
        busy.profile = "selfhosted.loop"

        def file(name: str, read: Any) -> Any:
            given = MagicMock(spec=discord.Attachment)
            given.filename, given.content_type, given.size = name, "text/plain", 5
            given.url, given.read = f"https://cdn.discord.test/{name}", AsyncMock(side_effect=read)
            return given

        async def quick() -> bytes:
            return b"bytes"

        more.attachments = [file("quick.txt", quick)]
        more.attachments += [file(f"slow{n}.txt", asyncio.Event().wait) for n in range(3)]
        async with busy:
            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(discord_bot, "_OFFER_FILES_S", 0.2)
                async with hang_limit("the offer"):
                    await room.bot.on_message(more)
            (text,), (media,) = busy.offered, busy.media
            assert "slow0.txt" in text and [block.get("filename") for block in media] == [
                "quick.txt"
            ]
        assert await room.row(more) == (True, "taken", False, True)


@pytest.mark.parametrize("meanwhile", ["its turn starts", "it waits again", "nothing"])
async def test_a_marker_that_comes_up_late_belongs_to_its_own_wait(
    db_committing_engine: AsyncEngine, db_clean: None, meanwhile: str
) -> None:
    async with open_room(db_committing_engine) as room:
        bot, message = room.bot, room.message(where=room.thread())
        asked, go_on = asyncio.Event(), asyncio.Event()

        async def slow(_emoji: str) -> None:
            asked.set()
            await go_on.wait()

        message.add_reaction.side_effect = slow
        first = bot._markers[id(message)] = _Marker()  # pyright: ignore[reportPrivateUsage]
        showing = asyncio.create_task(bot._show_marker(message, first, "⌛"))  # pyright: ignore[reportPrivateUsage]
        async with hang_limit("the reaction"):
            await asked.wait()
        if meanwhile != "nothing":
            bot._retire_marker(message)  # pyright: ignore[reportPrivateUsage]
        if meanwhile == "it waits again":
            again = bot._markers[id(message)] = _Marker()  # pyright: ignore[reportPrivateUsage]
            again.shown = "⌛"
        go_on.set()
        assert await showing is (meanwhile == "nothing")
        assert _reactions(message)[1] == (["⌛"] if meanwhile == "its turn starts" else [])
        bot._retire_marker(message)  # pyright: ignore[reportPrivateUsage]
        await room.settle()
        assert _reactions(message)[1] == ["⌛"], "one mark goes up, and it comes off once"


async def test_a_marker_that_replaces_another_takes_it_off(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        bot, message = room.bot, room.message(where=room.thread())
        marker = bot._markers[id(message)] = _Marker()  # pyright: ignore[reportPrivateUsage]
        for emoji in ("⌛", "⌛", "👀"):
            assert await bot._show_marker(message, marker, emoji, promise=False)  # pyright: ignore[reportPrivateUsage]
        await room.settle()
        assert _reactions(message)[1] == ["⌛"]
        bot._retire_marker(message)  # pyright: ignore[reportPrivateUsage]
        await room.settle()
        assert _reactions(message)[1] == ["⌛", "👀"]


@pytest.mark.parametrize("slow", [False, True])
async def test_a_message_shows_no_waiting_marker_once_its_turn_runs(
    db_committing_engine: AsyncEngine, db_clean: None, slow: bool
) -> None:
    """`slow`: what decides its marker is still being read when the queue starts its turn."""
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        busy, more = Busy(room, thread), room.message("more", where=thread)
        reads = room.bot._message_feature_on  # pyright: ignore[reportPrivateUsage]
        reading, its_turn, ends = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def read(*args: Any, **given: Any) -> bool:
            if slow and args[0] is more:
                reading.set()
                await its_turn.wait()
            return await reads(*args, **given)

        async def runs(turn: Turn) -> None:
            its_turn.set()
            await ends.wait()
            await turn.card()

        busy.later = runs
        room.bot._message_feature_on = read  # type: ignore[method-assign]
        async with hang_limit("the follow-up"), busy:
            arriving = asyncio.create_task(room.bot.on_message(more))
            await (reading.wait() if slow else arriving)
            assert _reactions(more) == (([] if slow else ["⌛"]), [])
            busy.go_on.set()
            await its_turn.wait()
            await arriving
            for _ in range(20):
                await asyncio.sleep(0)
            assert _reactions(more) == (([], []) if slow else (["⌛"], ["⌛"]))
            ends.set()
        assert await room.row(more) == CARD


@pytest.mark.parametrize("what", ["lost", "stops"])
async def test_nothing_promises_a_turn_once_the_process_may_not_act(
    db_committing_engine: AsyncEngine, db_clean: None, what: str
) -> None:
    async with open_room(db_committing_engine, replay_minutes=15) as room:
        thread = room.thread()
        more, later = room.message("more", where=thread), room.message("later", where=thread)
        reads = room.bot._message_feature_on  # pyright: ignore[reportPrivateUsage]

        async def ends(*args: Any, **given: Any) -> bool:
            if args[0] is later and args[2] == "status_reactions":
                room.heartbeat.lost.set() if what == "lost" else room.bot.stop_intake()
            return await reads(*args, **given)

        room.bot._message_feature_on = ends  # type: ignore[method-assign]
        async with Busy(room, thread) as busy:
            await room.bot.on_message(more)
            assert _reactions(more) == (["⌛"], [])
            told = len(busy.sent())
            await room.bot.on_message(later)
            assert _reactions(later) == ([], []) and len(busy.sent()) == told


async def test_an_error_after_a_follow_up_was_queued_does_not_cost_its_turn(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        more = room.message("more", where=thread)
        reads = room.bot._message_feature_on  # pyright: ignore[reportPrivateUsage]

        async def breaks(*args: Any, **given: Any) -> bool:
            if args[2] == "status_reactions":
                raise RuntimeError("no answer")
            return await reads(*args, **given)

        async with Busy(room, thread) as busy:
            room.bot._message_feature_on = breaks  # type: ignore[method-assign]
            with capture_logs() as logs:
                await room.bot.on_message(more)
            room.bot._message_feature_on = reads  # type: ignore[method-assign]
        failures = [log["event"] for log in logs if log["log_level"] in ("warning", "error")]
        assert failures == ["discord.queue.after_add_failed"]
        assert await room.row(more) == CARD, "the queue has it: this failure is not its ending"
        assert busy.sent() == ["card", "card"]


async def _card(turn: Turn) -> None:
    await turn.card()


async def test_an_offer_nobody_can_settle_gets_one_uncertain_notice(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        await _agent_is(room, "daimon")
        thread = room.thread()
        busy, more = Listening(room, thread), room.message("more", where=thread)
        busy.status = "unknown"
        async with busy:
            await room.bot.on_message(more)
            assert await room.sql(
                "SELECT offered_intent_id IS NOT NULL FROM discord_message_admissions"
                " WHERE message_id = :id",
                id=str(more.id),
            )
        assert len(room.turns) == 1, "the reply may have it: it must not be answered twice"
        await room.sql(
            "UPDATE discord_message_admissions SET pass_seen_at = now() - interval '601 s'"
            " WHERE message_id = :id",
            id=str(more.id),
        )
        assert await eventually(lambda: _free(room, more)), "the queue lets go of it"
        await room.pass_once()
        assert busy.sent() == ["card", UNSURE_NOTICE]
        assert await room.row(more) == (True, "unknown", True, True)


async def _free(room: Room, message: Any) -> bool:
    return not room.holds(message)


# --- Opening mentions ---


async def test_an_opening_mention_waits_in_a_thread_that_is_busy_and_runs_there(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        opener = room.message("<@999> opener")

        async def later(turn: Turn) -> None:
            if turn.given["in_thread"] is None:
                await turn.open(thread)
                raise AssertionError("another turn has that thread")
            await turn.card()

        busy = Busy(room, thread)
        busy.later = later
        async with busy:
            await room.bot.on_message(opener)
            assert len(room.turns) == 2 and await room.row(opener) == WAITS
            assert busy.task is not None and not busy.task.done(), "the first turn goes on"
        assert _texts(room) == ["first", "opener", "opener"]
        assert room.turns[2].given["in_thread"] is thread
        assert await room.row(opener) == CARD
        assert room.told() == [] and busy.sent() == ["card", "card"]
        assert _reactions(opener)[1].count("⌛") == _reactions(opener)[0].count("⌛") == 1


async def test_follow_ups_of_a_new_thread_wait_for_the_turn_that_opened_it(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        opened, go_on, threads = asyncio.Event(), asyncio.Event(), list[Any]()

        async def script(turn: Turn) -> None:
            if turn.given["in_thread"] is None:
                threads.append(room.thread(turn.message.id))
                await turn.open(threads[0])
                opened.set()
                await go_on.wait()
            await turn.card()

        room.script = script
        opener = room.message("<@999> opener")
        task = asyncio.create_task(room.bot.on_message(opener))
        async with hang_limit("the thread"):
            await opened.wait()
        follow_up = room.message("next", where=threads[0])
        await room.bot.on_message(follow_up)
        assert len(room.turns) == 1
        go_on.set()
        await task
        assert _texts(room) == ["opener", "next"]
        assert [await room.row(m) for m in (opener, follow_up)] == [CARD, CARD]
        assert threads[0].id not in room.bot._processing  # pyright: ignore[reportPrivateUsage]


async def test_a_thread_that_cannot_be_opened_is_one_notice(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message()

        async def script(_turn: Turn) -> None:
            raise _ThreadOpenFailed("no permission")

        room.script = script
        await room.bot.on_message(message)
        assert room.told() == [THREAD_OPEN_FAILED_NOTICE]
        assert room.channel.send.await_args.kwargs["reference"].message_id == message.id
        assert await room.row(message) == TOLD
        message.reply.assert_not_awaited()


@pytest.mark.parametrize("lost", ["deleted", "rule"])
async def test_nothing_about_an_opening_mention_goes_to_the_channel_instead_of_its_thread(
    db_committing_engine: AsyncEngine, db_clean: None, lost: str
) -> None:
    """Its thread goes away, or gets a rule against posting, while the failure is recorded."""
    async with open_room(db_committing_engine) as room:
        message, threads = room.message(), list[Any]()

        async def script(turn: Turn) -> None:
            threads.append(room.thread(message.id))
            await turn.open(threads[0])
            raise RuntimeError("the turn broke")

        room.script = script
        task: asyncio.Task[None] | None = None
        ending = asyncio.Event()
        end = room.bot._messages.end  # pyright: ignore[reportPrivateUsage]

        async def held_up(*args: Any) -> bool:
            async with room.row_locked(message):
                waiting = asyncio.create_task(end(*args))
                await room.waits_for_a_lock()
                if lost == "deleted":
                    room.bot._thread_stops.signal(  # pyright: ignore[reportPrivateUsage]
                        message.id, reason="gone", code=10003, phase="event"
                    )
                else:
                    await room.protect(message.id)
            ending.set()
            return await waiting

        room.bot._messages.end = held_up  # type: ignore[method-assign]
        task = asyncio.create_task(room.bot.on_message(message))
        async with hang_limit("the failed turn"):
            await task
        assert ending.is_set()
        assert room.told() == [] and room.told(threads[0]) == []
        assert await room.row(message) == TOLD, "closed: nothing may ever be said there"
        await room.pass_once()
        assert room.told() == []


# --- The hand-over to a card ---


async def test_a_message_another_process_took_runs_nowhere_here_and_the_rest_runs(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        one, two = (room.message(words, where=thread) for words in ("one", "two"))
        busy = Busy(room, thread)

        async def later(turn: Turn) -> None:
            if turn.text == "one\n\ntwo":
                await room.sql(
                    "UPDATE discord_message_admissions SET owner_key = 5 WHERE message_id = :id",
                    id=str(one.id),
                )
            await turn.card()

        busy.later = later
        async with busy:
            await room.bot.on_message(one)
            await room.bot.on_message(two)
        assert _texts(room) == ["first", "one\n\ntwo", "two"]
        assert await room.row(one) == (False, None, False, False)
        assert await room.row(two) == CARD
        assert busy.sent() == ["card", "card"]
        assert await room.sql("SELECT count(*) FROM turn_card_intents") == 2


@pytest.mark.parametrize("landed", [True, False])
async def test_a_hand_over_whose_commit_raises_gives_one_notice_and_no_second_answer(
    db_committing_engine: AsyncEngine, db_clean: None, landed: bool
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        message = room.message(where=thread)
        room.faults.fail_commit("INSERT INTO turn_card_intents", landed=landed)
        await room.bot.on_message(message)
        await room.settle()
        assert room.faults.broken == 1 and len(room.told(thread)) == 1
        assert await room.row(message) == TOLD
        await room.sql("UPDATE turn_card_intents SET status = 'retired'")
        await room.pass_once()
        assert len(room.told(thread)) == 1 and await room.row(message) == TOLD


@pytest.mark.parametrize("error", ["refused", "thread gone"])
async def test_a_card_that_cannot_be_posted_is_told_where_possible(
    db_committing_engine: AsyncEngine, db_clean: None, error: str
) -> None:
    async with open_room(db_committing_engine) as room:
        message, threads = room.message(), list[Any]()

        async def post() -> int:
            raise refused(50013, 403) if error == "refused" else refused(10003, 404)

        async def script(turn: Turn) -> None:
            threads.append(room.thread(message.id))
            await turn.open(threads[0])
            await turn.card(post=post)

        retired: list[int | None] = []
        retire = room.bot._retire_gone_thread  # pyright: ignore[reportPrivateUsage]

        async def noted(tenant_id: Any, thread_id: int | None) -> None:
            retired.append(thread_id)
            await retire(tenant_id, thread_id)

        room.bot._retire_gone_thread = noted  # type: ignore[method-assign]
        room.script = script
        await room.bot.on_message(message)
        await room.settle()
        assert retired == [message.id], "the turn's own thread, not the parent channel"
        assert room.told() == [] and len(room.told(threads[0])) == (1 if error == "refused" else 0)
        assert await room.row(message) == TOLD
        await room.pass_once()
        assert room.told() == []


@pytest.mark.parametrize(
    ("silent_for_s", "uncertain"), [(164.0, False), (166.0, True)], ids=["fresh", "late"]
)
async def test_a_failure_near_the_end_of_the_grace_is_told_as_uncertain(
    db_committing_engine: AsyncEngine, db_clean: None, silent_for_s: float, uncertain: bool
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        message = room.message(where=thread)

        async def post() -> int:
            assert room.heartbeat.confirmed_at is not None
            room.heartbeat.confirmed_at -= silent_for_s
            raise refused(50013, 403)

        async def script(turn: Turn) -> None:
            await turn.card(post=post)

        room.script = script
        await room.bot.on_message(message)
        await room.settle()
        assert len(room.told(thread)) == 1
        assert (room.told(thread) == [UNSURE_NOTICE]) is uncertain


async def test_a_process_that_lost_its_messages_hands_none_to_a_card(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        message = room.message(where=thread)

        async def script(turn: Turn) -> None:
            room.heartbeat.lost.set()
            await turn.card()

        room.script = script
        await room.bot.on_message(message)
        await room.settle()
        assert await room.sql("SELECT count(*) FROM turn_card_intents") == 0
        assert room.told(thread) == [] and await room.row(message) == WAITS


@pytest.mark.parametrize("replay", [0, 15])
@pytest.mark.parametrize("opening", [True, False])
@pytest.mark.parametrize(("stops_at", "written"), [("FOR UPDATE", 0), (DECIDE, 1)])
async def test_a_stop_on_either_side_of_the_cards_write_takes_back_both_the_card_and_the_messages(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    replay: int,
    opening: bool,
    stops_at: str,
    written: int,
) -> None:
    """It begins while the rows are locked, or after the check under that lock."""
    async with open_room(db_committing_engine, replay_minutes=replay) as room:
        thread, writes, at_card = room.thread(), list[str](), list[int]()
        message = room.message(where=None if opening else thread)

        async def script(turn: Turn) -> None:
            if opening:
                await turn.open(thread)
            room.faults.at_statement(stops_at, room.bot.stop_intake)
            room.faults.at_statement(DECIDE, lambda: writes.append("decided"))
            try:
                await turn.card()
            finally:
                at_card.append(len(writes))

        room.script = script
        with capture_logs() as logs:
            await room.bot.on_message(message)
        await room.settle()
        assert at_card == [written] and [e for e in logs if e["log_level"] == "error"] == []
        assert await room.sql("SELECT count(*) FROM turn_card_intents") == 0
        await room.bot._messages.close()  # pyright: ignore[reportPrivateUsage]
        told = room.told() + room.told(thread)
        if replay or opening:
            assert await room.row(message) == WAITS and told == [], "the next process's"
        else:
            assert await room.row(message) == TOLD and told == [FAILED_NOTICE]


async def test_a_process_that_lost_its_messages_after_the_hand_over_tells_nobody(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        message = room.message(where=thread)

        async def post() -> int:
            room.heartbeat.lost.set()
            raise refused(50013, 403)

        async def script(turn: Turn) -> None:
            await turn.card(post=post)

        room.script = script
        await room.bot.on_message(message)
        await room.settle()
        assert room.told(thread) == [], "others may have told it by now"
        assert await room.row(message) == (True, "failed", False, True), "a debt, for the next"


async def test_what_was_told_is_recorded_although_the_process_lost_its_messages_meanwhile(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """A true receipt is never thrown away: without it the next process would tell it again."""
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        message = room.message(where=thread)

        async def post() -> int:
            raise refused(50013, 403)

        async def sent(**_: object) -> object:
            room.heartbeat.lost.set()
            return SimpleNamespace(id=1)

        async def script(turn: Turn) -> None:
            thread.send.side_effect = sent
            await turn.card(post=post)

        room.script = script
        await room.bot.on_message(message)
        await room.settle()
        assert len(room.told(thread)) == 1 and await room.row(message) == TOLD


async def test_a_turn_cancelled_before_its_card_is_up_is_left_to_card_recovery(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread, posting = room.thread(), asyncio.Event()
        message = room.message(where=thread)

        async def post() -> int:
            posting.set()
            await asyncio.Event().wait()
            return 1

        async def script(turn: Turn) -> None:
            await turn.card(post=post)

        room.script = script
        task = asyncio.create_task(room.bot.on_message(message))
        async with hang_limit("the card's post"):
            await posting.wait()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await room.settle()
        await room.pass_once()
        assert room.told(thread) == [] and await room.row(message) == CARD


async def test_a_failure_after_the_card_is_up_goes_onto_the_card(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread, shown = room.thread(), list[str]()
        message = room.message(where=thread)

        async def script(turn: Turn) -> None:
            await turn.card()

            async def end_card(text: str) -> bool:
                shown.append(text)
                return True

            turn.given["failure_surface"].end_card = end_card
            raise RuntimeError("the turn broke")

        room.script = script
        await room.bot.on_message(message)
        await room.settle()
        assert len(shown) == 1 and room.told(thread) == ["card"]
        assert await room.row(message) == CARD


async def test_a_failure_nobody_could_record_is_told_once_and_recorded_later(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        message = room.message(where=thread)

        async def post() -> int:
            room.faults.fail_commit(DECIDE, times=9)
            raise refused(50013, 403)

        async def script(turn: Turn) -> None:
            await turn.card(post=post)

        room.script = script
        await room.bot.on_message(message)
        assert await eventually(lambda: _told(room, thread, 1))
        room.faults.clear()
        await room.pass_once()
        await room.settle()
        assert await room.row(message) == TOLD
        await room.pass_once()
        assert len(room.told(thread)) == 1


async def _told(room: Room, place: Any, times: int) -> bool:
    return len(room.told(place)) == times


async def test_an_unprompted_turn_writes_no_row(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        before = await room.sql("SELECT count(*) FROM discord_message_admissions")
        room.script = answers_unasked
        await _speak_up(room, room.message("just talking", where=thread))
        assert [turn.hand for turn in room.turns] == [None]
        assert await room.sql("SELECT count(*) FROM discord_message_admissions") == before


async def test_an_unprompted_turn_does_not_decide_a_message_that_became_a_mention(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """It is edited while the turn has its thread and no card yet."""
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        message = room.message("just talking", where=thread)
        rows: list[Any] = []

        async def script(turn: Turn) -> None:
            if turn.hand is None:
                await room.bot.on_message(message, edited=True)
                rows.append(await room.row(message))
            await turn.card()
            rows.append(await room.row(message))

        room.script = script
        await _speak_up(room, message)
        assert rows == [WAITS, WAITS, CARD] and len(room.turns) == 2


async def _speak_up(room: Room, message: Any) -> None:
    """The bot decides by itself to answer in a thread."""
    thread = message.channel
    room.bot._participation_pending[thread.id] = _ParticipationBatch([message], first_at=0.0)  # pyright: ignore[reportPrivateUsage]
    yes: Any = SimpleNamespace(
        resolve=AsyncMock(), should_respond=AsyncMock(return_value=True), record=AsyncMock()
    )
    await room.bot._participation_fire(  # pyright: ignore[reportPrivateUsage]
        thread, guild_id=str(room.guild.id), tenant_id=TENANT, responder=yes
    )


async def answers_unasked(turn: Turn) -> None:
    assert turn.hand is None


async def test_a_turn_that_says_nothing_of_its_message_is_a_bug_the_next_round_repairs(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        message = room.message(where=thread)
        room.script = _nothing
        await room.bot.on_message(message)
        assert await room.row(message) == WAITS and not room.holds(message)
        await room.pass_once()
        assert room.told(thread) == [FAILED_NOTICE] and await room.row(message) == TOLD


async def test_a_turn_whose_thread_is_taken_by_nobody_leaves_the_thread_free(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """A process that is stopping takes no thread, at any of the places that do."""
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        room.bot._messages.stop()  # pyright: ignore[reportPrivateUsage]
        await room.bot.on_message(room.message(where=thread))
        await room.bot._archive_when_idle(thread)  # pyright: ignore[reportPrivateUsage]
        await room.bot.dispatch_continuations_in_thread(
            tenant_id=TENANT, thread=thread, guild_id=str(room.guild.id)
        )
        assert room.turns == [] and room.told(thread) == []
        thread.edit.assert_not_awaited()
        assert thread.id not in room.bot._processing  # pyright: ignore[reportPrivateUsage]
