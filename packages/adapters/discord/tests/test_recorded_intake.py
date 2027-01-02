"""What arrives while messages are recorded: who claims it, and how it ends when nothing runs."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import replace
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import discord
import pytest
from daimon.adapters.discord import bot as discord_bot
from daimon.adapters.discord import message_lifecycle
from daimon.adapters.discord.bot import GLOBAL_CAP_NOTICE, TENANT_CAP_NOTICE, DaimonBot
from daimon.core.config import AllowedWorkspacesSettings
from daimon.core.membership import Membership
from daimon.core.stores import workflow_waits
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.notices import FAILED_NOTICE, REFUSED_NOTICE
from daimon.testing.hang_limit import hang_limit
from daimon.testing.message_processes import LONG_DEAD_S
from daimon.testing.workflows import make_world
from sqlalchemy.ext.asyncio import AsyncEngine

from .recorded_room import BOB, CHANNEL, GUILD, TENANT, Room, Turn, open_room

LOOK = "SELECT EXISTS (SELECT * \nFROM discord_message_admissions"
CLAIM = "INSERT INTO discord_message_admissions"
SERVER = "SELECT tenants.id,"
DECIDE = "UPDATE discord_message_admissions SET"


async def _failing(turn: Turn) -> None:
    raise RuntimeError("the turn broke")


async def test_a_mention_gets_one_owner_one_turn_and_its_card_ends_it(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message, seen = room.message(), list[Any]()

        async def script(turn: Turn) -> None:
            seen.append(await room.row(message))
            await turn.open(room.thread())
            await turn.card()

        room.script = script
        await asyncio.gather(room.bot.on_message(message), room.bot.on_message(message))
        await room.settle()
        assert seen == [(False, None, False, True)], "claimed once, by this process"
        assert await room.row(message) == (True, "card", False, True)
        assert room.told() == []
        assert not room.holds(message), "the message is let go of"


async def test_one_message_delivered_twice_at_once_is_answered_once(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message(where=room.thread())
        await asyncio.gather(*(room.bot.on_message(message) for _ in range(2)))
        await room.settle()
        assert len(room.turns) == 1 and await room.row(message) == (True, "card", False, True)
        assert await room.sql("SELECT count(*) FROM discord_message_admissions") == 1


@pytest.mark.parametrize("limit", ["tenant", "deployment"])
async def test_a_refusal_is_recorded_before_it_is_sent(
    db_committing_engine: AsyncEngine, db_clean: None, limit: str
) -> None:
    async with open_room(db_committing_engine) as room:
        room.fill(limit)
        message, at_send = room.message(), list[Any]()

        async def send(**_: object) -> object:
            at_send.append(await room.row(message))
            return object()

        room.channel.send.side_effect = send
        await room.bot.on_message(message)
        await room.settle()
        assert at_send == [(True, "refused", False, True)], "decided, and not yet shown"
        assert await room.row(message) == (True, "refused", True, True)
        assert room.told() == [TENANT_CAP_NOTICE if limit == "tenant" else GLOBAL_CAP_NOTICE]
        await room.pass_once()
        assert len(room.told()) == 1 and room.turns == []


async def test_a_refusal_that_could_not_be_sent_is_told_by_the_next_round(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        room.fill("tenant")
        message = room.message()
        room.channel.send.side_effect = [discord.ConnectionClosed(cast(Any, _Closed()), shard_id=0)]
        await room.bot.on_message(message)
        assert await room.row(message) == (True, "refused", False, True)
        room.channel.send.side_effect = None
        await room.pass_once()
        assert room.told() == [TENANT_CAP_NOTICE, REFUSED_NOTICE]
        assert await room.row(message) == (True, "refused", True, True)


class _Closed:
    close_code = 1006


async def test_a_refusal_that_cannot_be_recorded_says_nothing_yet(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        room.fill("tenant")
        message = room.message()
        room.faults.fail_commit(DECIDE, times=9)
        await room.bot.on_message(message)
        room.faults.clear()
        assert room.told() == [] and await room.row(message) == (False, None, False, True)
        await room.pass_once()
        assert room.told() == [FAILED_NOTICE]
        assert await room.row(message) == (True, "failed", True, True)


@pytest.mark.parametrize("landed", [True, False])
async def test_a_claim_whose_answer_was_lost_gives_exactly_one_notice(
    db_committing_engine: AsyncEngine, db_clean: None, landed: bool
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message()
        room.faults.fail_commit(CLAIM, landed=landed)
        await room.bot.on_message(message)
        assert room.turns == [], "nobody knew whether the message was claimed"
        if landed:
            assert room.told() == [] and await room.row(message) == (False, None, False, True)
        else:
            assert len(room.told()) == 1
            assert await room.row(message) == (True, "failed", True, True)
        await room.pass_once()
        await room.pass_once()
        assert len(room.told()) == 1
        assert await room.row(message) == (True, "failed", True, True)


async def test_a_resumed_message_whose_claim_fails_waits_for_the_next_round(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message(where=room.thread())
        await room.left_by(None, message, owner_key=room.me)
        room.faults.fail_commit("FROM discord_message_admissions")
        await room.bot.on_message(message, resume_admitted=True)
        assert room.told(message.channel) == []
        assert await room.row(message) == (False, None, False, True)
        await room.pass_once()
        assert room.told(message.channel) == [FAILED_NOTICE]


@pytest.mark.parametrize("routed", [False, True])
async def test_when_the_database_is_away_only_a_first_delivery_says_so(
    db_committing_engine: AsyncEngine, db_clean: None, routed: bool
) -> None:
    """The second delivery cannot know that the first one is being answered."""
    async with open_room(db_committing_engine) as room:
        message = room.message()
        if routed:
            await room.left_by("writer", message, silent_for_s=0.0)
        room.faults.fail_commit(CLAIM, times=2)
        await room.bot.on_message(message)
        assert len(room.told()) == (0 if routed else 1)
        assert room.turns == []


class _Pool:
    """The bot's database pool, with a step of the test's own before each connection."""

    def __init__(self, real: Any, before: Callable[[], Awaitable[None]]) -> None:
        self._real, self._before = real, before

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)

    @contextlib.asynccontextmanager
    async def __call__(self) -> AsyncIterator[Any]:
        await self._before()
        async with self._real() as session:
            yield session


def _after_both_claims_fail(room: Room, then: Callable[[], Awaitable[None]]) -> None:
    """Run `then` once, before the first connection the bot asks for after its failed claims."""
    claims, steps = list[None](), [then]

    async def before() -> None:
        if len(claims) == 2 and steps:
            await steps.pop()()

    room.faults.at_statement(CLAIM, lambda: claims.append(None))
    room.faults.fail_commit(CLAIM, times=2)
    room.bot.runtime = replace(
        room.bot.runtime, sessionmaker=cast(Any, _Pool(room.bot.runtime.sessionmaker, before))
    )


@pytest.mark.parametrize(
    ("meanwhile", "told"),
    [("its rule cannot be read", 1), ("the database is away", 1), ("the server is retired", 0)],
)
async def test_a_notice_without_a_row_goes_where_the_server_was_not_read_as_retired(
    db_committing_engine: AsyncEngine, db_clean: None, meanwhile: str, told: int
) -> None:
    """In a server that a set list does not name, so its row is read before each notice."""
    async with open_room(db_committing_engine) as room:
        message, settings = room.message(), cast(Any, room.bot.runtime.settings)
        settings.allowed_workspaces = AllowedWorkspacesSettings(discord=("1",))

        async def then() -> None:
            if meanwhile == "its rule cannot be read":
                room.faults.fail_statement("FROM tenant_access_policies")
            elif meanwhile == "the database is away":
                room.faults.away = True
            else:
                await room.sql("UPDATE tenants SET retired_at = now() WHERE id = :id", id=TENANT)

        _after_both_claims_fail(room, then)
        await room.bot.on_message(message)
        room.faults.away = False
        assert len(room.told()) == told
        assert room.turns == [] and await room.row(message) is None
        rule = meanwhile == "its rule cannot be read"
        assert room.faults.broken == 2 + rule, "both claims, and the rule"


async def test_a_channel_that_was_read_as_protected_gets_no_notice_without_a_row(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """It was open when the message arrived, and the rule cannot be read a second time."""
    async with open_room(db_committing_engine) as room:
        message = room.message()

        async def protect() -> None:
            await room.protect(CHANNEL)
            room.faults.fail_statement("FROM tenant_access_policies", after=1)

        _after_both_claims_fail(room, protect)
        await room.bot.on_message(message)
        assert room.told() == [] and room.turns == [] and await room.row(message) is None
        assert room.faults.broken == 2, "both claims; the rule was not read again"


@pytest.mark.parametrize(
    ("listed", "protected", "told"), [(True, False, 1), (False, False, 1), (False, True, 0)]
)
async def test_a_rule_that_cannot_be_read_in_time_leaves_time_for_the_rest(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    listed: bool,
    protected: bool,
    told: int,
) -> None:
    """Only the first read hangs: of the channel in a listed server, of the server otherwise."""
    async with open_room(db_committing_engine) as room:
        message, settings = room.message(), cast(Any, room.bot.runtime.settings)
        if not listed:
            settings.allowed_workspaces = AllowedWorkspacesSettings(discord=("1",))

        free = asyncio.Event()

        async def no_connection_is_free() -> None:
            if protected:
                await room.protect(CHANNEL)
            await free.wait()

        _after_both_claims_fail(room, no_connection_is_free)
        with monkeypatch.context() as patch:
            patch.setattr(discord_bot, "_MAY_SEND_ONCE_S", 0.5)
            patch.setattr(message_lifecycle, "SAY_S", 3.0)
            async with hang_limit("the notice"):
                await room.bot.on_message(message)
        free.set()
        assert len(room.told()) == told and room.turns == []


async def test_a_server_that_was_read_as_retired_hears_nothing_when_later_reads_fail(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message, settings = room.message(), cast(Any, room.bot.runtime.settings)
        settings.allowed_workspaces = AllowedWorkspacesSettings(discord=("1",))
        await room.sql(
            "UPDATE tenants SET archived_at = now(), retired_at = now() WHERE id = :id", id=TENANT
        )
        reads = list[None]()

        def the_database_goes_away() -> None:
            reads.append(None)
            room.faults.away = len(reads) == 2  # the workflows look first

        room.faults.at_statement(SERVER, the_database_goes_away)
        await room.bot.on_message(message)
        assert room.faults.away, "the server's row was read, and nothing after it"
        room.faults.away = False
        assert room.told() == [] and room.turns == [] and await room.row(message) is None


async def test_a_duplicate_that_fails_leaves_the_running_answer_alone(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message()
        running, go_on = asyncio.Event(), asyncio.Event()

        async def script(turn: Turn) -> None:
            await turn.open(room.thread())
            running.set()
            await go_on.wait()
            await turn.card()

        room.script = script
        first = asyncio.create_task(room.bot.on_message(message))
        async with hang_limit("the first turn"):
            await running.wait()
        # Its look at the server's record, which comes before its claim, fails.
        room.faults.fail_statement(SERVER)
        await room.bot.on_message(message)
        assert room.faults.broken == 1, "the duplicate did fail"
        assert await room.row(message) == (False, None, False, True), "it decided nothing"
        go_on.set()
        await first
        assert len(room.turns) == 1 and room.told() == []
        assert await room.row(message) == (True, "card", False, True)


async def test_a_first_delivery_that_fails_before_its_claim_says_so_once(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message()
        room.faults.fail_statement(SERVER, after=1)  # the workflows look first
        await room.bot.on_message(message)
        assert room.faults.broken == 1
        assert len(room.told()) == 1 and await room.row(message) is None, "no row, as on main"


async def test_a_message_another_process_decided_is_not_told_again(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message()

        async def script(turn: Turn) -> None:
            await room.sql(
                "UPDATE discord_message_admissions SET handled = true, ending = 'failed',"
                " decided_at = now(), owner_key = 5 WHERE message_id = :id",
                id=str(message.id),
            )
            raise RuntimeError("the turn broke")

        room.script = script
        await room.bot.on_message(message)
        assert room.told() == []
        assert await room.row(message) == (True, "failed", False, False)


# --- Workflows ---


@pytest.mark.parametrize("how", ["live", "edit", "scan"])
@pytest.mark.parametrize("mode", ["writer", "reader"])
async def test_a_workflow_published_later_does_not_start_on_an_answered_message(
    db_committing_engine: AsyncEngine, db_clean: None, how: str, mode: str
) -> None:
    """A reader keeps main's order, workflows first, and so starts the workflow once more."""
    async with open_room(db_committing_engine, mode=mode) as room:
        message = room.message()
        await room.left_by("writer", message, silent_for_s=0.0, handled=True, ending="card")
        await room.workflow_listens()
        await room.bot.on_message(message, startup_replay=how == "scan", edited=how == "edit")
        await room.settle()
        assert await room.workflow_starts() == (0 if mode == "writer" else 1)
        assert room.turns == []


async def test_a_workflow_takes_a_new_mention_and_leaves_no_row(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        await room.workflow_listens()
        message = room.message()
        await room.bot.on_message(message)
        await room.settle()
        assert await room.workflow_starts() == 1
        assert await room.row(message) is None and room.turns == []


@pytest.mark.parametrize("listens", [False, True])
async def test_a_live_mention_goes_on_although_the_look_for_an_earlier_delivery_failed(
    db_committing_engine: AsyncEngine, db_clean: None, listens: bool
) -> None:
    """The ordinary way, workflows first."""
    async with open_room(db_committing_engine) as room:
        if listens:
            await room.workflow_listens()
        message = room.message()
        room.faults.fail_statement(LOOK)
        await room.bot.on_message(message)
        await room.bot.on_message(message)
        await room.settle()
        assert room.faults.broken == 1
        assert await room.workflow_starts() == int(listens) and len(room.turns) == 1 - listens


@pytest.mark.parametrize("how", ["edit", "scan"])
@pytest.mark.parametrize("before", ["a workflow took it", "answered", "nobody had it"])
async def test_a_message_that_comes_again_starts_nothing_where_its_look_fails(
    db_committing_engine: AsyncEngine, db_clean: None, how: str, before: str
) -> None:
    """It can have run before. What a workflow took has no row that would say so. An edit comes
    only once, so its sender is told; a scan comes again with the next start, and is silent."""
    async with open_room(db_committing_engine) as room:
        message = room.message()

        async def comes_again() -> None:
            if how == "edit":
                await room.bot.on_raw_message_edit(room.edit_of(message))
            else:
                await room.bot.on_message(message, startup_replay=True)
            await room.settle()

        if before == "answered":
            await room.left_by("writer", message, silent_for_s=0.0, handled=True, ending="card")
        if before != "nobody had it":
            await room.workflow_listens()
        if before == "a workflow took it":
            await room.bot.on_message(message)
        started, row = await room.workflow_starts(), await room.row(message)
        assert started == int(before == "a workflow took it") and (row is None or row[0])
        room.faults.fail_statement(LOOK)
        await comes_again()
        assert room.faults.broken == 1
        assert await room.workflow_starts() == started and await room.row(message) == row
        assert room.turns == [] and len(room.told()) == int(how == "edit")
        if how == "scan":
            await comes_again()
            assert await room.workflow_starts() == started
            assert len(room.turns) == int(before == "nobody had it"), "the next look answers it"


async def test_a_live_mention_whose_look_and_claim_both_fail_gets_an_error(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message()
        room.faults.fail_statement(LOOK)
        room.faults.fail_commit(CLAIM, times=2)
        await room.bot.on_message(message)
        await room.settle()
        assert room.faults.broken == 3 and await room.row(message) is None
        assert len(room.told()) == 1 and room.turns == []


# --- Membership ---


def _leaves_at(room: Room, statement: str, message: Any) -> list[asyncio.Task[None]]:
    """The author leaves the server each time `statement` runs. Discord, asked, says so."""
    left = list[asyncio.Task[None]]()
    event: Any = SimpleNamespace(guild_id=GUILD, user=SimpleNamespace(id=message.author.id))

    def leaves() -> None:
        before = asyncio.all_tasks()
        room.bot.dispatch("raw_member_remove", event)
        left.extend(asyncio.all_tasks() - before)

    room.faults.at_statement(statement, leaves)
    return left


async def test_a_member_removed_while_the_look_waits_gets_no_turn(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        asked = AsyncMock(return_value=Membership(is_member=False))
        room.bot.membership_resolver._fetch = asked  # pyright: ignore[reportPrivateUsage]

        async def own_admission(turn: Turn) -> None:
            await DaimonBot._orchestrate(  # pyright: ignore[reportPrivateUsage]
                room.bot, turn.message, str(GUILD), TENANT, **turn.given
            )

        room.script = own_admission
        message = room.message(where=room.thread())
        left = _leaves_at(room, LOOK, message)
        await room.arrives(message)
        await asyncio.gather(*left)
        await room.settle()
        assert len(left) == 1 and len(room.turns) == 1
        asked.assert_awaited_once()
        [told] = room.told(message.channel)
        assert "can't accept your request here" in told
        assert await room.row(message) == (True, "refused", True, True)


async def _asks(room: Room) -> int:
    """A workflow's open question in this server; the id of its post."""
    nodes = {"ok": {"kind": "approval", "next": "f"}, "f": {"kind": "finish"}}
    async with room.sessions() as session:
        tenant = await get_tenant(session, TENANT)
        world = await make_world(session, nodes, "ok", tenant=tenant)
    run, post = await world.run(), room.message().id
    wait_id = await world.park(run.id, "ok")
    async with room.sessions.begin() as session:
        await workflow_waits.record_post(
            session,
            tenant_id=TENANT,
            wait_id=wait_id,
            platform="discord",
            channel_id=str(CHANNEL),
            thread_id=None,
            message_id=str(post),
            addressee_account_id=None,
        )
    return post


@pytest.mark.parametrize("leaves", [False, True])
@pytest.mark.parametrize("mode", ["writer", "reader"])
async def test_an_answer_to_a_workflow_records_its_author_as_a_member_on_arrival(
    db_committing_engine: AsyncEngine, db_clean: None, mode: str, leaves: bool
) -> None:
    """One who leaves while the workflow takes the answer has left."""
    async with open_room(db_committing_engine, mode=mode) as room:
        asked = AsyncMock(return_value=Membership(is_member=False))
        resolver = room.bot.membership_resolver
        resolver._fetch = asked  # pyright: ignore[reportPrivateUsage]
        message = room.message("well", mentions=False)
        message.reference = SimpleNamespace(message_id=await _asks(room))
        left = _leaves_at(room, "workflow_wait_posts", message) if leaves else []
        await room.arrives(message)
        await asyncio.gather(*left)
        message.reply.assert_awaited_once()
        assert room.turns == [] and bool(left) == leaves
        found = await resolver.resolve(TENANT, str(GUILD), str(message.author.id))
        assert found.is_member is not leaves and asked.await_count == int(leaves)


# --- Typed stop ---


async def test_a_typed_stop_is_recorded_before_the_reply_stops(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        stop = room.message("<@999> stop", where=thread)
        cancel, seen, running = asyncio.Event(), list[Any](), asyncio.Event()

        async def script(turn: Turn) -> None:
            room.bot._typed_stops.watch(
                thread.id, cancel=cancel, requester_id=turn.message.author.id
            )  # pyright: ignore[reportPrivateUsage]
            running.set()
            await cancel.wait()
            seen.append(await room.row(stop))
            await turn.card()

        room.script = script
        first = asyncio.create_task(room.bot.on_message(room.message(where=thread)))
        async with hang_limit("the reply, and its stop"):
            await running.wait()
            await room.bot.on_message(stop)
            await first
        assert seen == [(True, "refused", True, True)]
        assert room.told(thread) == ["Stopping this reply.", "card"]
        await room.pass_once()
        assert len(room.told(thread)) == 2


@pytest.mark.parametrize("why", ["not recorded", "from history"])
async def test_a_typed_stop_that_may_not_act_stops_nothing(
    db_committing_engine: AsyncEngine, db_clean: None, why: str
) -> None:
    async with open_room(db_committing_engine) as room:
        thread = room.thread()
        cancel, running, go_on = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def script(turn: Turn) -> None:
            if not running.is_set():
                room.bot._typed_stops.watch(thread.id, cancel=cancel, requester_id=111)  # pyright: ignore[reportPrivateUsage]
                running.set()
                await go_on.wait()
            await turn.card()

        room.script = script
        first = asyncio.create_task(room.bot.on_message(room.message(where=thread)))
        async with hang_limit("the reply"):
            await running.wait()
        stop = room.message("<@999> stop", where=thread)
        if why == "not recorded":
            room.faults.fail_commit(DECIDE, times=9)
        await room.bot.on_message(stop, startup_replay=why == "from history")
        room.faults.clear()
        assert not cancel.is_set() and room.told(thread) == []
        go_on.set()
        await first
        await room.settle()
        if why == "not recorded":
            await room.pass_once()
            assert room.told(thread) == ["card", FAILED_NOTICE]
        else:  # It is about a reply that is over: an ordinary message, which waited its turn.
            assert room.told(thread) == ["card", "card"]


# --- Age ---


@pytest.mark.parametrize("how", ["scan", "edit"])
@pytest.mark.parametrize("mode", ["writer", "reader"])
async def test_a_message_older_than_the_ledger_is_not_claimed(
    db_committing_engine: AsyncEngine, db_clean: None, how: str, mode: str
) -> None:
    async with open_room(db_committing_engine, mode=mode) as room:
        await room.workflow_listens()
        old, young = room.message(minutes_ago=60.1), room.message(minutes_ago=59)
        given = {"startup_replay": how == "scan", "edited": how == "edit"}
        await room.bot.on_message(old, **given)
        await room.settle()
        assert (await room.row(old), await room.workflow_starts()) == (None, 0)
        await room.bot.on_message(young, **given)
        await room.settle()
        assert await room.workflow_starts() == 1


async def test_a_message_that_grows_too_old_during_its_own_checks_is_not_claimed(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """Its row was pruned while the look for that row waited for a connection."""
    async with open_room(db_committing_engine) as room:
        message, waited = room.message(minutes_ago=59.9), list[bool]()

        look = room.bot._routed_as_chat  # pyright: ignore[reportPrivateUsage]

        async def slow_look(*args: Any, **given: Any) -> bool:
            found = await look(*args, **given)
            waited.append(found)
            message.id = room.message(minutes_ago=60.1).id
            return found

        room.bot._routed_as_chat = slow_look  # type: ignore[method-assign]
        await room.bot.on_message(message, startup_replay=True)
        assert waited == [False] and await room.row(message) is None and room.turns == []


async def test_a_message_that_grows_too_old_while_its_claim_waits_is_left_as_it_was(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message(minutes_ago=59.9)
        left = SimpleNamespace(id=message.id)
        await room.left_by("writer", message, silent_for_s=LONG_DEAD_S)
        async with room.row_locked(left):
            arriving = asyncio.create_task(room.bot.on_message(message, edited=True))
            await room.waits_for_a_lock()
            message.id = room.message(minutes_ago=60.1).id
        async with hang_limit("the claim"):
            await arriving
        assert await room.row(left) == (False, None, False, False), "its owner is still the dead"
        assert room.turns == [] and room.told() == []


@pytest.mark.parametrize("too_old", [False, True])
async def test_a_second_try_at_a_claim_does_not_take_an_old_message_either(
    db_committing_engine: AsyncEngine, db_clean: None, too_old: bool
) -> None:
    async with open_room(db_committing_engine) as room:
        message, again = room.message(), room.bot._claim_in_doubt  # pyright: ignore[reportPrivateUsage]
        given: Any = {"tenant_id": TENANT, "quiet": True, "storing": False}
        given["too_old"] = lambda: too_old
        await again(message, room.channel, RuntimeError("no answer"), **given)
        assert await room.row(message) == (None if too_old else (True, "failed", True, True))


@pytest.mark.parametrize("try_", ["first", "second"])
async def test_a_stop_during_the_claim_stores_no_message_that_grew_too_old(
    db_committing_engine: AsyncEngine, db_clean: None, try_: str
) -> None:
    """A stop stores what arrives. This one's row, with its answer, can be pruned by now."""
    async with open_room(db_committing_engine) as room:
        message, young = room.message(minutes_ago=59.9), True
        arrived = SimpleNamespace(id=message.id)

        def stops() -> None:
            nonlocal young
            message.id, young = room.message(minutes_ago=60.1).id, False
            room.bot.stop_intake()

        room.faults.at_statement("INSERT INTO discord_message_admissions", stops)
        if try_ == "first":
            await room.bot.on_message(message, edited=True)
        else:
            given: Any = {"tenant_id": TENANT, "quiet": True, "storing": False}
            given["too_old"] = lambda: not young
            await room.bot._claim_in_doubt(  # pyright: ignore[reportPrivateUsage]
                message, room.channel, RuntimeError("no answer"), **given
            )
        assert not young and await room.row(arrived) is None
        assert room.turns == [] and room.told() == []


# --- A refusal ---


@pytest.mark.parametrize("decides", ["this one", "another", "nobody"])
async def test_only_who_ends_a_refused_message_shows_that_the_channel_is_protected(
    db_committing_engine: AsyncEngine, db_clean: None, decides: str
) -> None:
    """The refusal comes from admission: the channel was protected after the first look."""
    async with open_room(db_committing_engine) as room:
        signal = room.bot._signal_protected_channel = AsyncMock()  # type: ignore[method-assign]

        async def script(turn: Turn) -> None:
            await room.protect(CHANNEL)
            if decides == "another":
                await room.sql("UPDATE discord_message_admissions SET owner_key = owner_key + 1")
            if decides == "nobody":
                room.heartbeat.lost.set()
            await DaimonBot._orchestrate(  # pyright: ignore[reportPrivateUsage]
                room.bot, turn.message, str(GUILD), TENANT, **turn.given
            )

        room.script = script
        await room.bot.on_message(room.message())
        assert signal.await_count == (1 if decides == "this one" else 0)
        signal.reset_mock()
        await room.bot.on_message(room.message())  # the first look finds the rule now
        assert signal.await_count == (0 if decides == "nobody" else 1)


@pytest.mark.parametrize("mode", ["writer", "reader"])
@pytest.mark.parametrize("lost", ["never", "looking", "reacting"])
async def test_the_signal_of_a_protected_channel_ends_where_the_messages_are_lost(
    db_committing_engine: AsyncEngine, db_clean: None, lost: str, mode: str
) -> None:
    async with open_room(db_committing_engine, mode=mode) as room:
        message, looks = room.message(), room.bot._message_feature_on  # pyright: ignore[reportPrivateUsage]
        await room.protect(CHANNEL)

        def loses(at: str) -> None:
            if at == lost:
                room.heartbeat.lost.set()

        async def look(*args: Any, **given: Any) -> bool:
            loses("looking")
            await looks(*args, **given)
            return True

        room.bot._message_feature_on = look  # type: ignore[method-assign]
        message.add_reaction.side_effect = lambda _emoji: loses("reacting")
        message.author.send = AsyncMock()
        await room.bot.on_message(message)
        shown = (message.add_reaction.await_count, message.author.send.await_count)
        reached = {"never": (1, 1), "looking": (0, 0)}.get(lost, (1, 0))
        assert shown == (reached if mode == "writer" else (1, 1))


@pytest.mark.parametrize("lost", [False, True])
async def test_a_process_that_lost_its_messages_offers_no_other_agent(
    db_committing_engine: AsyncEngine, db_clean: None, lost: bool
) -> None:
    async with open_room(db_committing_engine) as room:
        offer = room.bot._offer_after_refusal = AsyncMock()  # type: ignore[method-assign]
        show = room.bot._show_turn_error  # pyright: ignore[reportPrivateUsage]

        async def then(*args: Any, **given: Any) -> bool:
            shown = await show(*args, **given)
            if lost:
                room.heartbeat.lost.set()
            return shown

        room.bot._show_turn_error = then  # type: ignore[method-assign]

        async def script(turn: Turn) -> None:
            turn.given["failure_surface"].private_offer = object()
            raise AdmissionDenied(reason="cap_exceeded")

        room.script = script
        await room.bot.on_message(room.message(where=room.thread()))
        assert offer.await_count == (0 if lost else 1)


# --- A process that may not act ---


async def test_a_process_that_lost_its_messages_claims_and_says_nothing(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine) as room:
        message = room.message()
        assert room.heartbeat.confirmed_at is not None
        room.heartbeat.confirmed_at -= LONG_DEAD_S
        assert not room.bot.runtime.ownership_lost.is_set()
        await room.bot.on_message(message)
        assert await room.row(message) == (False, None, False, True), "kept for the next process"
        assert room.bot.runtime.ownership_lost.is_set(), "the whole process stops now"
        # A beat that gets through later changes nothing: others may have the messages by now.
        room.heartbeat.confirmed_at += LONG_DEAD_S
        later = room.message(author=BOB)
        await room.bot.on_message(later)
        await room.pass_once()
        assert room.told() == [] and room.turns == []
        assert await room.row(later) == (False, None, False, True)


async def test_the_next_process_tells_and_the_slow_one_then_sends_nothing(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """The refusal's commit is slow, its process is judged dead meanwhile, and its next
    heartbeat still succeeds."""
    async with open_room(db_committing_engine) as old:
        message = old.message()
        old.fill("tenant")
        async with open_room(db_committing_engine) as new:
            new.channel.send.side_effect = None

            async def commit_is_slow() -> None:
                await old.sql(
                    "UPDATE message_workers SET last_seen_at = now() - interval '181 s'"
                    " WHERE owner_key = :key",
                    key=old.me,
                )
                assert old.heartbeat.confirmed_at is not None
                old.heartbeat.confirmed_at -= LONG_DEAD_S
                await new.pass_once()
                assert new.told() == [REFUSED_NOTICE]
                # Something here asks while it is silent, as its own heartbeat does.
                assert old.bot._messages.may_act() is False  # pyright: ignore[reportPrivateUsage]
                old.heartbeat.confirmed_at += LONG_DEAD_S

            permission = old.bot._may_send  # pyright: ignore[reportPrivateUsage]

            async def look(*args: Any) -> Any:
                old.bot._messages.owns()  # pyright: ignore[reportPrivateUsage]
                answer = await permission(*args)
                await commit_is_slow()
                return answer

            old.bot._messages._permission = look  # pyright: ignore[reportPrivateUsage]
            await old.bot.on_message(message)
            assert old.told() == []
            assert await new.row(message) == (True, "refused", True, True)


# --- The switch is off ---


async def test_a_reader_writes_nothing_new_and_leaves_other_readers_rows(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine, mode="reader") as room:
        others = [room.message(author=BOB) for _ in range(3)]
        await room.left_by("reader", others[0], silent_for_s=0.0)
        await room.left_by("reader", others[1], silent_for_s=LONG_DEAD_S)
        await room.left_by(None, others[2])
        before = await _table(room)
        await room.pass_once()
        assert await _table(room) == before, "byte for byte"

        mine, refused = room.message(), room.message(author=BOB)
        await room.bot.on_message(mine)
        room.fill("tenant")
        await room.bot.on_message(refused)
        assert "hand" not in room.turns[0].given and "in_thread" not in room.turns[0].given
        assert await room.row(mine) == (True, None, False, True)
        assert await room.row(refused) == (True, None, False, True)
        assert room.told() == [TENANT_CAP_NOTICE]


async def test_the_switch_off_still_finishes_what_a_dead_writer_owed(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    async with open_room(db_committing_engine, mode="reader") as room:
        waiting, failed, refused, shown, card = (room.message() for _ in range(5))
        dead = {"silent_for_s": LONG_DEAD_S}
        now = discord.utils.utcnow()
        decided = {"handled": True, "decided_at": now}
        await room.left_by("writer", waiting, **dead)
        await room.left_by("writer", failed, **dead, ending="failed", **decided)
        await room.left_by("writer", refused, **dead, ending="refused", **decided)
        await room.left_by("writer", shown, **dead, ending="failed", shown_at=now, **decided)
        await room.left_by("writer", card, **dead, ending="card", **decided)
        await room.pass_once()
        assert sorted(room.told()) == sorted([FAILED_NOTICE, FAILED_NOTICE, REFUSED_NOTICE])
        assert await room.row(waiting) == (True, "failed", True, True)
        assert await room.row(failed) == (True, "failed", True, True)
        assert await room.row(refused) == (True, "refused", True, True)
        assert await room.row(shown) == (True, "failed", True, False)
        assert await room.row(card) == (True, "card", False, False)
        await room.pass_once()
        assert len(room.told()) == 3


async def _table(room: Room) -> Any:
    return await room.sql(
        "SELECT json_agg(t ORDER BY message_id)::text FROM discord_message_admissions t"
    )
