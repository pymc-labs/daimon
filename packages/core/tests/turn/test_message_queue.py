"""The follow-up queue: who has each message, when it runs, and what becomes of it.

Every row is real and committed. `message_queue_world.World` scripts the platform, the
backend and each fault; `World.order` is what happened, in order.
"""

import asyncio
import gc
from collections.abc import AsyncIterator, Callable, Collection, Coroutine
from contextlib import AsyncExitStack, suppress
from typing import Any, cast

import pytest
from daimon.core.stores.message_endings import Key, Owed, decide_at_card, take_over, uncertain
from daimon.core.turn import hosted_io, message_endings, message_queue, steering
from daimon.core.turn.message_endings import Abandoned, start_live_failure
from daimon.core.turn.message_queue import Ask, Leaving
from daimon.testing import stopped_clock as stopped_clock_module
from daimon.testing.hang_limit import HANG_LIMIT_S
from daimon.testing.stopped_clock import StoppedClock, stopped_clock
from mux.errors import ProviderError
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from ..conftest import wait_for_pg_blocker
from ..stores.row_lock_race import backend
from ..stores.test_message_endings import (
    BODY,
    JUST_NOW,
    LIVE_WRITER,
    ME,
    OFFER,
    OTHER,
    A,
    B,
    C,
    _clock,
    _register_processes,
)
from .message_queue_world import (
    CARD,
    MARKED,
    NEVER_S,
    REFUSED,
    ROWS,
    TABLE,
    TAKEN,
    THREAD,
    TOLD,
    UNKNOWN,
    UNTOLD,
    WAITING,
    At,
    D,
    DatabaseDown,
    Fault,
    Message,
    World,
    until,
)
from .test_reported_inputs import HELLO, Harness, Setting

ENDED = ProviderError("conflict", retryable=False, native_code="turn_not_running")
a, b, c, d = Message(A), Message(B), Message(C), Message(D)


@pytest.fixture
async def sessions(
    db_clean: None, db_committing_engine: AsyncEngine
) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    async with db_committing_engine.begin() as connection:
        await connection.run_sync(lambda sync: TABLE.create(sync, checkfirst=False))
    try:
        factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
        async with factory.begin() as session:
            await _register_processes(session)
        yield factory
    finally:
        async with db_committing_engine.begin() as connection:
            await connection.run_sync(lambda sync: TABLE.drop(sync, checkfirst=False))


@pytest.fixture
async def w(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[World]:
    async with sessions() as session:
        since = await _clock(session)
    with pytest.MonkeyPatch.context() as bounds:
        bounds.setattr(stopped_clock_module, "_HANG_GUARD_S", HANG_LIMIT_S)
        world = World(sessions, monkeypatch, since)
        yield world
        await world.shut_down()


@pytest.fixture
async def clock(w: World) -> AsyncIterator[StoppedClock]:
    with stopped_clock() as stopped:
        w.clock_is_stopped()
        yield stopped


def no_tokens(w: World) -> bool:
    return not w.held._tokens


# Ownership and tokens.


async def test_only_a_claimed_thread_can_be_owned_and_only_once(w: World) -> None:
    with pytest.raises(RuntimeError, match="the thread is not claimed"):
        w.queue.own(THREAD)
    assert w.add(a) == "unowned"
    w.claim(a)
    assert w.queue.own(THREAD) is None
    assert [w.add(a), w.add(b)] == ["duplicate", "added"]
    assert (w.held.held(A), w.held.held(B)) == (True, True)
    assert w.lease is not None
    w.lease.abandon()
    assert no_tokens(w)


async def test_a_lease_has_one_drain_at_a_time_and_none_once_released(w: World) -> None:
    task = await w.busy()
    assert w.lease is not None
    with pytest.raises(RuntimeError, match="the thread is being drained"):
        await w.lease.drain(compose=w.compose, run=w.run)
    w.paused["a"].set()
    await task
    with pytest.raises(RuntimeError, match="the thread was let go"):
        await w.lease.drain(compose=w.compose, run=w.run)
    with pytest.raises(RuntimeError, match="the thread was let go"):
        w.lease.start_turn()


@pytest.mark.parametrize("started", [False, True])
async def test_a_task_that_never_releases_loses_the_thread_but_no_token(
    w: World, started: bool
) -> None:
    """Cancelled before its first step it runs no `finally`, so only the callback is left."""
    await w.put(A)

    async def forget_to_release() -> None:
        assert started

    task = asyncio.create_task(forget_to_release())
    w.claim(a, task=task)
    lease = w.lease
    assert lease is not None
    if not started:
        task.cancel()
    with capture_logs() as logs:
        await asyncio.wait({task})
        await until(lambda: not lease.live)
    assert w.order == ["release thread", "ended a left"]
    assert [log["event"] for log in logs] == ["message_queue.lease_abandoned"]
    assert THREAD not in w.threads
    await lease.release(say=w.say)
    assert w.order == ["release thread", "ended a left"], "a late release changes nothing"
    await w.assert_rows({A: WAITING})


async def test_a_child_can_claim_for_the_task_that_runs_the_thread(w: World) -> None:
    parent_goes_on = asyncio.Event()

    async def child(parent: asyncio.Task[Any]) -> None:
        w.claim(a, task=parent)

    async def parent() -> None:
        me = asyncio.current_task()
        assert me is not None
        await asyncio.create_task(child(me))
        await parent_goes_on.wait()

    task = asyncio.create_task(parent())
    await until(lambda: w.lease)
    for _ in range(5):
        await asyncio.sleep(0)
    assert w.lease is not None and w.lease.live, "the child's end is not the lease's"
    parent_goes_on.set()
    await task
    await until(lambda: w.order)
    assert w.order == ["release thread", "ended a left"]
    assert no_tokens(w)


@pytest.mark.parametrize("ending", ["returns", "cancelled", "cancelled before it starts"])
async def test_a_carried_message_is_held_until_its_task_is_done(w: World, ending: str) -> None:
    goes_on = asyncio.Event()

    async def admit_again() -> None:
        await goes_on.wait()

    task = asyncio.create_task(admit_again())
    w.queue.carry([A, B], task)
    if ending != "cancelled before it starts":
        await asyncio.sleep(0)
    assert (w.held.held(A), w.held.held(B)) == (True, True)
    if ending == "returns":
        goes_on.set()
    else:
        task.cancel()
    await asyncio.wait({task})
    await asyncio.sleep(0)
    assert no_tokens(w)


async def test_a_carried_task_nobody_else_keeps_is_not_collected(w: World) -> None:
    done: list[str] = []

    async def admit_again() -> None:
        await asyncio.get_running_loop().create_future()

    def start() -> None:
        w.queue.carry([A], asyncio.create_task(admit_again()))

    start()
    await asyncio.sleep(0)
    gc.collect()
    assert w.held.held(A)
    (task,) = w.queue._shared._carried
    task.add_done_callback(lambda _: done.append("done"))
    task.cancel()
    await until(lambda: done)
    assert no_tokens(w)


async def test_a_thread_can_be_claimed_again_while_its_last_leftovers_are_told(
    w: World,
) -> None:
    await w.put(A, B)
    w.instead["a"] = _raises
    w.slow["say a"] = "gate"
    with pytest.raises(ZeroDivisionError):
        await w.start(a)
    first = w.leaving
    await until(lambda: w.waiting_calls)
    await w.start(b)
    assert w.leaving is not None
    assert w.leaving is not first
    await w.leaving
    assert first is not None and first.live
    await w.assert_rows({A: UNTOLD, B: CARD}, held={A})
    w.gate.set()
    await first
    await until(lambda: not w.passes._joined)
    assert w.order == [
        "run a",
        "release thread",
        "may_post a",
        "decide a",
        "run b",
        "release thread",
        "say a",
        "confirm a",
        "ended a failed",
    ]
    await w.assert_rows({A: TOLD, B: CARD})


async def test_leftovers_are_ended_whether_or_not_anybody_waits_for_them(w: World) -> None:
    await w.put(A)
    w.claim(a)
    w.slow["say a"] = "gate"
    leaving = w.let_go()
    assert w.lease is not None and w.lease.release() is leaving

    async def wait() -> None:
        await leaving

    waiter = asyncio.create_task(wait())
    await until(lambda: w.waiting_calls)
    waiter.cancel()
    await asyncio.wait({waiter})
    assert waiter.cancelled() and leaving.live
    w.gate.set()
    await w.finished()
    assert w.order.count("release thread") == 1
    assert w.ended_as == {"a": ["failed"]}
    await w.assert_rows({A: TOLD})


async def test_a_notice_that_hangs_costs_the_next_message_nothing(
    w: World, clock: StoppedClock
) -> None:
    await w.put(A, B)
    w.claim(a, b)
    w.slow["say a"] = "hang"
    leaving = w.let_go()
    await until(lambda: w.waiting_calls and w.ended_as == {"b": ["failed"]})
    await clock.advance(9.9)
    assert leaving.live
    await clock.advance(0.1)
    await clock.finish(w.finished())
    assert w.ended_as == {"a": ["failed"], "b": ["failed"]}
    await w.assert_rows({A: UNTOLD, B: TOLD})


async def test_an_ending_that_fails_costs_the_next_message_nothing(w: World) -> None:
    await w.put(A, B)
    w.claim(a, b)
    w.slow["decide a"] = "raise"
    w.let_go()
    await w.finished()
    assert w.ended_as == {"b": ["failed"], "a": ["left"]}
    await w.assert_rows({A: WAITING, B: TOLD})


async def test_a_worker_that_is_stuck_is_cut_off_and_writes_nothing_later(
    w: World, clock: StoppedClock
) -> None:
    """The decision swallows its cancel; what it does afterwards must not reach the row."""
    await w.put(A)
    w.new_queue(deadline_s=100.0)
    w.claim(a)
    w.faults["decide"] = ["stubborn"]
    w.let_go()
    await until(lambda: w.waiting_calls)
    closing = asyncio.create_task(w.queue.close())
    await clock.advance(29)
    assert not closing.done() and w.held.held(A)
    await clock.advance(1)
    await clock.finish(closing)
    assert no_tokens(w)
    assert w.open == 1 and not w.queue._shared.under_way, "the pass waits for this one"
    assert w.order == ["release thread", "may_post a", "decide a", "ended a left"]
    w.gate.set()
    await until(lambda: not w.open)
    assert w.order == ["release thread", "may_post a", "decide a", "ended a left"]
    await w.assert_rows({A: WAITING})


async def test_a_decision_out_of_time_writes_nothing_while_its_leaving_goes_on(
    w: World, clock: StoppedClock
) -> None:
    """The call is revoked at its own deadline, not only at the end."""
    await w.put(A, B)
    w.claim(a, b)
    w.slow.update({"decide a": "stubborn", "say b": "hang"})
    w.let_go()
    await until(lambda: w.waiting_calls == 2)
    await clock.advance(5)
    w.gate.set()
    await until(lambda: w.open == 0)
    assert w.leaving is not None and w.leaving.live
    await w.assert_rows({A: WAITING, B: UNTOLD}, held={B})
    w.leaving.finish()


@pytest.mark.parametrize("what", ["release", "ended"])
async def test_an_adapter_callback_that_raises_stops_nothing(
    w: World, what: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    await w.put(A, B)
    w.claim(a, b)

    def fails(*_: object) -> None:
        w.threads.discard(THREAD)
        raise ZeroDivisionError

    monkeypatch.setattr(w.queue._shared, what, fails)
    with capture_logs() as logs:
        w.let_go()
        await w.finished()
    assert [(log["event"], log["error_type"]) for log in logs] == [
        (f"message_queue.{what}_failed", "ZeroDivisionError")
    ] * (1 if what == "release" else 2)
    await w.assert_rows({A: TOLD, B: TOLD})


async def _raises(_messages: object, _handed: object) -> Collection[Key]:
    raise ZeroDivisionError


async def test_messages_can_be_handed_to_tasks_that_admit_them_again(w: World) -> None:
    """One whose task cannot start is ended like any other; nothing is told for the rest."""
    await w.put(A, B)
    w.claim(a, b)
    goes_on = asyncio.Event()

    def resume(message: Message) -> asyncio.Task[Any]:
        if message is b:
            raise ZeroDivisionError
        return asyncio.create_task(goes_on.wait())

    w.let_go(resume=resume)
    await w.finished()
    assert w.order == ["release thread", "may_post b", "decide b", "say b", "confirm b"] + [
        "ended b failed"
    ]
    await w.assert_rows({A: WAITING, B: TOLD}, held={A})
    goes_on.set()
    await until(lambda: no_tokens(w))


async def test_nothing_is_admitted_again_at_a_stop(w: World) -> None:
    await w.put(A)
    w.claim(a)
    w.queue.stop()

    resumed: list[Message] = []

    def resume(message: Message) -> asyncio.Task[Any]:
        resumed.append(message)
        return asyncio.create_task(asyncio.sleep(0))

    w.let_go(resume=resume)
    await w.finished()
    assert resumed == []
    await w.assert_rows({A: TOLD})


async def test_a_process_that_loses_its_messages_between_two_of_them_admits_no_more(
    leaves: World,
) -> None:
    w = leaves
    await w.put(A, B, C)
    w.claim(a, b, c)
    resumed: list[Message] = []

    def resume(message: Message) -> asyncio.Task[Any]:
        resumed.append(message)
        w.owns = len(resumed) < 2
        return asyncio.create_task(asyncio.sleep(0))

    w.let_go(resume=resume)
    await w.finished()
    await until(lambda: no_tokens(w))
    assert resumed == [a, b]
    assert w.ended_as == {"c": ["left"]}
    await w.assert_rows({A: WAITING, B: WAITING, C: WAITING})


# Scheduling.


async def test_a_batch_is_what_waited_when_the_drain_looked(w: World) -> None:
    """A free offer keeps its place in it; what arrives meanwhile runs in the next one."""
    x, ben, cat = Message(A), Message(B, "ben"), Message(D, "cat")
    task = await w.busy("a")
    await w.put(B, D)
    assert w.add(ben) == "added"
    w.answers["c"] = ENDED
    await w.put(C)
    assert await w.offer(Message(C)) == "queued"
    assert w.add(cat) == "added"
    w.faults["release_offer"] = ["gate"]
    w.paused[x.name].set()
    await until(lambda: w.waiting_calls)
    late: Key = ("s", "e")
    await w.put(late)
    assert w.add(Message(late, "ben")) == "added"
    w.gate.set()
    await task
    assert w.composed == ["a", "b c d", "e"]
    assert [line for line in w.order if line.startswith("run")] == [
        "run a",
        "run b",
        "run c",
        "run d",
        "run e",
    ]
    await w.finished()
    await w.assert_rows({A: CARD, B: CARD, C: CARD, D: CARD, late: CARD})


async def test_a_message_that_arrives_while_the_batch_vanishes_still_runs(w: World) -> None:
    task = await w.busy()
    await w.offered(b)
    async with w.sessions.begin() as session:
        await session.execute(text("UPDATE message_queue_shared SET owner_key = 7 WHERE id = 'b'"))
    w.answers["b"] = ENDED
    w.faults["release_offer"] = ["gate"]
    w.paused["a"].set()
    await until(lambda: w.waiting_calls)
    await w.put(C)
    assert w.add(c) == "added"
    w.gate.set()
    await task
    await w.finished()
    assert w.composed == ["a", "c"]
    assert w.ended_as == {"b": ["lost"]}
    await w.assert_rows({A: CARD, B: {**MARKED, "owner_key": 7}, C: CARD})


async def test_a_batch_is_grouped_once_and_run_in_that_order(w: World) -> None:
    await w.put(A, B, C, D)
    await w.start(a, Message(B, "ben"), c, Message(D, "ben"))
    assert w.composed == ["a b c d"]
    assert w.order == ["run a c", "run b d", "release thread"]
    await w.finished()
    await w.assert_rows({A: CARD, B: CARD, C: CARD, D: CARD})


@pytest.mark.parametrize("ending", ["raises", "cancelled"])
async def test_a_turn_that_breaks_leaves_every_message_told_once(w: World, ending: str) -> None:
    await w.put(A, B)
    ben = Message(B, "ben")

    async def breaks(*_: object) -> Collection[Key]:
        assert (w.entry_of(A), w.entry_of(B)) == ("running", "flying")
        if ending == "raises":
            raise ZeroDivisionError
        await asyncio.Event().wait()
        return ()

    w.instead["a"] = breaks
    task = w.start(a, ben)
    if ending == "cancelled":
        await until(lambda: w.order)
        task.cancel()
    await asyncio.wait({task})
    assert task.cancelled() is (ending == "cancelled")
    await w.finished()
    assert w.order[:2] == ["run a", "release thread"]
    ends = ["may_post {0}", "decide {0}", "say {0}", "confirm {0}", "ended {0} failed"]
    assert w.about("a") == ["run a", *(line.format("a") for line in ends)]
    assert w.about("b") == [line.format("b") for line in ends]
    await w.assert_rows({A: TOLD, B: TOLD})


async def test_what_a_turn_handed_over_is_not_ended_by_its_later_error(w: World) -> None:
    await w.put(A)

    async def breaks_after(messages: list[Message], handed: Any) -> Collection[Key]:
        assert not await w.hand_over(messages, handed)
        raise ZeroDivisionError

    w.instead["a"] = breaks_after
    with pytest.raises(ZeroDivisionError):
        await w.start(a)
    await w.finished()
    assert w.order == ["run a", "release thread"]
    await w.assert_rows({A: CARD})


async def test_a_hand_over_whose_answer_was_lost_is_not_told_as_failed(w: World) -> None:
    await w.put(A)

    async def loses_the_answer(messages: list[Message], _handed: Any) -> Collection[Key]:
        assert not await w.hand_over(messages, lambda _: None)
        raise ZeroDivisionError

    w.instead["a"] = loses_the_answer
    with pytest.raises(ZeroDivisionError):
        await w.start(a)
    await w.finished()
    assert w.order == ["run a", "release thread", "may_post a", "decide a", "ended a lost"]
    await w.assert_rows({A: CARD})


@pytest.mark.parametrize("drops_c", [False, True])
async def test_the_rest_of_a_turn_that_lost_a_message_runs_once(w: World, drops_c: bool) -> None:
    await w.put(A, C, D)
    await w.put(B, row={**WAITING, "owner_key": LIVE_WRITER})
    compose = w.compose

    def drop_on_the_second_look(messages: list[Message]) -> list[list[Message]]:
        if drops_c and b not in messages:
            w.dropped.add("c")
        return compose(messages)

    w.compose = drop_on_the_second_look
    await w.start(a, b, c, Message(D, "dan"))
    await w.finished()
    ran = "run a" if drops_c else "run a c"
    refused = ["decide c", "ended c dropped"] if drops_c else []
    assert w.order == ["run a b c", "ended b lost", *refused, ran, "run d", "release thread"]
    assert w.composed == ["a b c d", "a c"]
    await w.assert_rows(
        {
            A: CARD,
            B: {**WAITING, "owner_key": LIVE_WRITER},
            C: REFUSED if drops_c else CARD,
            D: CARD,
        }
    )


@pytest.mark.parametrize("returned", [(), (("s", "elsewhere"),)])
async def test_a_turn_that_keeps_its_messages_to_itself_is_an_error(
    w: World, returned: Collection[Key]
) -> None:
    """Success is never inferred; a loss that names no message of the turn would run it again
    for ever."""
    await w.put(A)

    async def returns(*_: object) -> Collection[Key]:
        return returned

    w.instead["a"] = returns
    with pytest.raises(RuntimeError, match="without handing over"):
        await w.start(a)
    await w.finished()
    assert w.ended_as == {"a": ["failed"]}
    await w.assert_rows({A: TOLD})


async def test_a_message_in_no_turn_ends_silently_and_is_held_until_then(w: World) -> None:
    await w.put(A, B)
    w.dropped.add("a")
    w.faults["decide"] = ["gate"]
    task = w.start(a, b)
    await until(lambda: w.waiting_calls)
    assert w.entry_of(A) == "flying"
    await w.assert_rows({A: WAITING, B: WAITING}, held={A, B})
    w.gate.set()
    await task
    await w.finished()
    assert w.order == ["decide a", "ended a dropped", "run b", "release thread"]
    assert w.composed == ["a b"]
    await w.assert_rows({A: REFUSED, B: CARD})


@pytest.mark.parametrize("on_stop", ["fail", "leave"])
async def test_a_message_in_no_turn_stays_silent_when_the_drain_is_cancelled(
    w: World, on_stop: Any
) -> None:
    """Even at a stop: it is neither told nor held for the next process."""
    w.on_stop = on_stop
    w.new_queue()
    await w.put(A)
    w.dropped.add("a")
    w.faults["decide"] = ["hang"]
    task = w.start(a)
    await until(lambda: w.waiting_calls)
    w.queue.stop()
    task.cancel()
    await asyncio.wait({task})
    await w.finished()
    assert w.order == ["decide a", "release thread", "decide a", "ended a dropped"]
    await w.assert_rows({A: REFUSED})


async def test_a_dropped_message_whose_ending_fails_is_ended_by_the_release(w: World) -> None:
    """It stays held until then, and the drain goes on: the pass would tell its sender."""
    ben = Message(B, "ben")
    await w.put(A, B)
    w.dropped.add("a")
    w.faults["decide"] = ["raise"]
    w.paused["b"] = asyncio.Event()
    task = w.start(a, ben)
    await until(lambda: w.up)
    assert w.add(a) == "duplicate"
    await w.passes.run_once()
    await w.assert_rows({A: WAITING, B: CARD}, held={A})
    w.paused["b"].set()
    await task
    await w.finished()
    await w.passes.run_once()
    assert w.order == ["decide a", "run b", "release thread", "decide a", "ended a dropped"]
    assert w.composed == ["a b"]
    await w.assert_rows({A: REFUSED, B: CARD})


async def test_a_dropped_message_is_not_ended_once_its_thread_was_let_go(w: World) -> None:
    """The close took the token back, so the row is the pass's; the drain was not cancelled."""
    await w.put(A)
    w.dropped.add("a")
    w.faults["decide"] = ["gate"]
    task = w.start(a)
    await until(lambda: w.waiting_calls)
    await w.queue.close()
    assert no_tokens(w)
    w.gate.set()
    await task
    assert w.ended_as == {"a": ["left"]}
    await w.assert_rows({A: WAITING})


async def test_a_stop_while_offers_are_resolved_starts_no_turn(w: World) -> None:
    task = await w.busy()
    await w.offered(b)
    w.answers["b"] = ENDED
    await w.put(C)
    assert w.add(c) == "added"
    w.faults["release_offer"] = ["gate"]
    w.paused["a"].set()
    await until(lambda: w.waiting_calls)
    w.queue.stop()
    w.gate.set()
    await task
    await w.finished()
    assert w.composed == ["a"]
    assert w.ended_as == {"b": ["failed"], "c": ["failed"]}
    await w.assert_rows({A: CARD, B: TOLD, C: TOLD})


async def test_a_stop_between_two_turns_starts_no_second_one(w: World) -> None:
    ben = Message(B, "ben")
    await w.put(A, B)
    w.paused["a"] = asyncio.Event()
    task = w.start(a, ben)
    await until(lambda: w.up)
    w.queue.stop()
    assert w.entry_of(B) == "flying"
    w.paused["a"].set()
    await task
    await w.finished()
    assert w.composed == ["a b"]
    assert [line for line in w.order if line.startswith("run")] == ["run a"]
    await w.assert_rows({A: CARD, B: TOLD})


# Offers.


async def test_a_message_is_marked_before_it_is_offered_and_recorded_once_taken(
    w: World,
) -> None:
    task = await w.busy()
    await w.offered(b)
    await w.assert_rows({B: MARKED}, held={B})
    assert w.reply is not None
    await w.reply.confirm("b")
    await w.assert_rows({B: TAKEN}, held={B})
    assert w.entry_of(B) == "offered", "the hook moves nothing"
    w.paused["a"].set()
    await task
    await w.finished()
    assert w.order == [
        "run a",
        "reserve_offer b",
        "post b",
        "record_taken b",
        "ended b taken",
        "release thread",
    ]
    assert w.known(B) is None
    await w.assert_rows({A: CARD, B: TAKEN})


@pytest.mark.parametrize(
    "why",
    [
        "inputs are not reported",
        "no card",
        "stopping before the hook",
        "closed",
        "an earlier offer is open",
    ],
)
async def test_a_reply_that_may_not_take_it_leaves_a_message_where_it_was(
    w: World, why: str
) -> None:
    w.reports_inputs = why != "inputs are not reported"
    task = await w.busy()
    await w.put(B)
    assert w.reply is not None
    if why == "no card":
        w.intent = None
    if why == "closed":
        w.reply.shut()
    if why == "an earlier offer is open":
        w.queue._shared.asks[B] = Ask(THREAD, None, OTHER, B, "b")
    offer = w.offer(b)
    if why == "stopping before the hook":
        await until(lambda: w.held.held(B))
        w.queue.stop()
    assert await offer == ("stopping" if why == "stopping before the hook" else "queued")
    assert (w.order, w.entry_of(B)) == (["run a"], "waiting")
    await w.assert_rows({B: WAITING}, held={B})
    w.paused["a"].set()
    await task


@pytest.mark.parametrize(
    ("responder", "answerer"),
    [("daimon", "Other"), ("daimon", None), (None, "Daimon")],
    ids=["another agent", "nobody", "the running agent is not known yet"],
)
async def test_a_message_another_agent_would_answer_is_not_offered(
    w: World, responder: str | None, answerer: str | None
) -> None:
    w.responder, w.answerer = responder, answerer
    task = await w.busy()
    await w.put(B)
    assert await w.offer(b) == "queued"
    assert w.lookups == (0 if responder is None else 1)
    assert (w.order, w.entry_of(B), w.known(B)) == (["run a"], "waiting", None)
    await w.assert_rows({B: WAITING}, held={B})
    w.paused["a"].set()
    await task
    assert w.order == ["run a", "run b", "release thread"]
    await w.assert_rows({A: CARD, B: CARD})


@pytest.mark.parametrize("fault", ["raise", "hang"])
async def test_a_lookup_that_fails_leaves_the_message_queued(
    w: World, clock: StoppedClock, fault: Fault
) -> None:
    task = await clock.finish(w.busy())
    await clock.finish(w.put(B))
    w.slow["lookup"] = fault
    with capture_logs() as logs:
        offer = w.offer(b)
        if fault == "hang":
            await until(lambda: w.waiting_calls)
            await clock.advance(10)
        assert await clock.finish(offer) == "queued"
    failure = "DatabaseDown" if fault == "raise" else "TimeoutError"
    assert [(log["event"], log["error_type"]) for log in logs] == [
        ("message_queue.answer_failed", failure)
    ]
    assert (w.order, w.entry_of(B), w.known(B)) == (["run a"], "waiting", None)
    await clock.finish(w.assert_rows({B: WAITING}, held={B}))
    w.paused["a"].set()
    await clock.finish(task)
    await clock.finish(w.assert_rows({A: CARD, B: CARD}))


async def test_a_cancel_during_the_lookup_reserves_nothing(w: World) -> None:
    task = await w.busy()
    await w.put(B)
    w.slow["lookup"] = "gate"
    offer = w.offer(b)
    await until(lambda: w.waiting_calls)
    offer.cancel()
    await asyncio.wait({offer})
    w.gate.set()
    await until(lambda: not message_queue._running)
    assert offer.cancelled()
    assert (w.order, w.entry_of(B), w.known(B)) == (["run a"], "waiting", None)
    await w.assert_rows({B: WAITING}, held={B})
    w.paused["a"].set()
    await task
    await w.assert_rows({A: CARD, B: CARD})


@pytest.mark.parametrize(
    "meanwhile",
    [
        "its own turn runs",
        "another turn runs",
        "let go",
        "let go and claimed again",
        "stop",
        "a turn the lease was not told of",
    ],
)
async def test_a_message_is_offered_only_to_the_turn_it_arrived_during(
    w: World, meanwhile: str
) -> None:
    """The same agent runs the later turn too, so only the fences tell them apart."""
    task = await w.busy()
    await w.put(B, C)
    w.paused["b"] = w.paused["c"] = asyncio.Event()
    w.slow["lookup"] = "gate"
    if meanwhile == "another turn runs":
        assert w.add(Message(C, "cat")) == "added"
    offer = w.offer(b)
    await until(lambda: w.waiting_calls)
    assert w.lease is not None
    if meanwhile == "its own turn runs":
        w.paused["a"].set()
        await until(lambda: "b" in w.up)
    elif meanwhile == "another turn runs":
        w.paused["a"].set()
        await until(lambda: "c" in w.up)
        assert w.entry_of(B) == "flying"
    elif meanwhile == "stop":
        w.queue.stop()
    elif meanwhile == "a turn the lease was not told of":  # So nobody shut the earlier reply.
        w.threads.start_turn(THREAD)
        w.threads.set_responder(THREAD, "daimon")
    else:
        w.lease.abandon()
        if meanwhile == "let go and claimed again":
            w.claim(b)
            assert w.lease is not None
            w.lease.start_turn()
            w.open_reply()
            w.threads.set_responder(THREAD, "daimon")
    before = list(w.order)
    w.gate.set()
    assert await offer == ("stopping" if meanwhile == "stop" else "queued")
    assert w.order == before
    assert w.known(B) is None
    row = CARD if meanwhile == "its own turn runs" else WAITING
    await w.assert_rows({B: row}, held=set() if row is CARD or meanwhile == "let go" else {B})
    for paused in w.paused.values():
        paused.set()
    await task


@pytest.mark.parametrize("begun", [False, True])
async def test_a_reply_of_an_earlier_turn_takes_nothing(w: World, begun: bool) -> None:
    """Also when the offer was made, and only its task had not started: nothing is marked."""
    task = await w.busy()
    await w.put(B)
    old = w.reply
    assert old is not None
    assert w.add(b) == "added"
    posting = old.offer("ann", "more", "b") if begun else None
    assert w.lease is not None
    w.lease.start_turn()
    if posting is not None:
        assert await posting is None
    assert await steering.offer(old, "ann", "more", "b") is False
    assert (w.order, w.entry_of(B)) == (["run a"], "waiting")
    w.paused["a"].set()
    await task


async def test_nothing_is_offered_without_a_lease_or_while_stopping(w: World) -> None:
    assert (
        await w.queue.offer_for_answer(THREAD, "ann", "more", "a", answer=w.who_answers) == "queued"
    )
    task = await w.busy()
    await w.put(B)
    assert w.add(b) == "added"
    w.queue.stop()
    assert (
        await w.queue.offer_for_answer(THREAD, "ann", "more", "b", answer=w.who_answers)
        == "stopping"
    )
    assert w.order == ["run a"]
    w.paused["a"].set()
    await task


async def test_a_mark_whose_hook_was_cancelled_before_it_locked_is_never_written(
    w: World,
) -> None:
    task = await w.busy()
    await w.put(B)
    w.faults["reserve_offer"] = ["stubborn"]
    offer = w.offer(b)
    await until(lambda: w.waiting_calls)
    assert w.reply is not None
    hook = w.reply._offers["b"]
    hook.cancel()
    await asyncio.wait({hook, offer})
    assert hook.cancelled()
    w.paused["b"] = asyncio.Event()
    w.paused["a"].set()
    await until(lambda: "b" in w.up)
    assert w.known(B) is None
    w.gate.set()
    await until(lambda: not w.open)
    await w.assert_rows({A: CARD, B: CARD})
    w.paused["b"].set()
    await task
    assert w.order == ["run a", "reserve_offer b", "release_offer b", "run b", "release thread"]


@pytest.mark.parametrize("fault", ["lost answer", "no answer", "raise", "hang"])
async def test_a_mark_nobody_heard_about_is_cleared_and_the_message_runs(
    w: World, clock: StoppedClock, fault: Fault
) -> None:
    task = await clock.finish(w.busy())
    await clock.finish(w.put(B))
    w.faults["reserve_offer"] = [fault]
    offer = w.offer(b)
    if fault in ("no answer", "hang"):
        await until(lambda: w.waiting_calls)
        await clock.advance(5)
    assert await clock.finish(offer) == "queued"
    assert (w.entry_of(B), w.known(B)) == ("offered", (None, False, True))
    committed = fault in ("lost answer", "no answer")
    await clock.finish(w.assert_rows({B: MARKED if committed else WAITING}, held={B}))
    w.paused["a"].set()
    await clock.finish(task)
    assert w.composed == ["a", "b"]
    assert w.order == ["run a", "reserve_offer b", "release_offer b", "run b", "release thread"]
    assert w.known(B) is None
    await clock.finish(w.assert_rows({A: CARD, B: CARD}))


async def test_a_mark_that_is_committing_is_waited_for_and_cleared(w: World) -> None:
    task = await w.busy()
    await w.put(B)
    w.faults["reserve_offer"] = ["slow commit"]
    offer = w.offer(b)
    await until(lambda: w.waiting_calls)
    assert w.reply is not None
    w.reply._offers["b"].cancel()
    await asyncio.wait({offer})
    w.paused["a"].set()
    await wait_for_pg_blocker(
        w.sessions, blocker=w.lock_holder, work=task, boundary="the clear behind the mark"
    )
    w.gate.set()
    await task
    assert w.order == ["run a", "reserve_offer b", "release_offer b", "run b", "release thread"]
    await w.assert_rows({A: CARD, B: CARD})


async def test_a_message_another_process_took_is_neither_offered_nor_run(w: World) -> None:
    task = await w.busy()
    theirs = {**WAITING, "owner_key": LIVE_WRITER}
    await w.put(B, row=theirs)
    assert await w.offer(b) == "queued"
    w.paused["a"].set()
    await task
    assert w.order == [
        "run a",
        "reserve_offer b",
        "release_offer b",
        "ended b lost",
        "release thread",
    ]
    await w.assert_rows({A: CARD, B: theirs})


async def test_an_offer_reads_as_taken_even_when_the_drain_settled_it_first(w: World) -> None:
    task = await w.busy()
    await w.put(B)
    w.slow["post b"] = "gate"
    w.answers["b"] = "processed"
    offer = w.offer(b)
    await until(lambda: w.waiting_calls)
    assert w.reply is not None
    await w.reply.confirm("b")
    w.paused["a"].set()
    await until(lambda: w.known(B) == ("taken", True, False))
    assert not offer.done()
    # The drain waits for the post in `settle`; take the message through it by hand.
    assert w.lease is not None
    await w.queue._shared.resolve(
        w.queue._shared.calls,
        [entry for _, entry in w.lease.offered.items()],
        w.lease.offered,
        w.lease.flying,
        live=lambda: True,
    )
    assert w.known(B) is None and w.ended_as == {"b": ["taken"]}
    w.gate.set()
    assert await offer == "taken"
    await task
    assert w.composed == ["a"]
    await w.assert_rows({A: CARD, B: TAKEN})


@pytest.mark.parametrize("fault", ["raise", "hang", "lost answer"])
@pytest.mark.parametrize("repeated_by", ["the drain", "the leaving", "the pass"])
async def test_a_record_that_failed_is_repeated_and_the_message_never_runs(
    w: World, clock: StoppedClock, repeated_by: str, fault: Fault
) -> None:
    """The answer goes on after one attempt; whoever has the message next tries again."""
    # The reply's hook, the drain and the leaving try once each.
    fails = {"the drain": 1, "the leaving": 2, "the pass": 3}[repeated_by]
    w.faults["record_taken"] = [fault, *["raise"] * (fails - 1)]  # type: ignore[list-item]
    task = await clock.finish(w.busy())
    await clock.finish(w.offered(b))
    assert w.reply is not None
    confirming = asyncio.create_task(w.reply.confirm("b"))
    if fault == "hang":
        await until(lambda: w.waiting_calls)
        await clock.advance(5)
    await clock.finish(confirming)
    assert w.known(B) == ("taken", False, False)
    w.paused["a"].set()
    await clock.finish(task)
    await clock.finish(w.finished())
    if repeated_by == "the pass":
        assert w.known(B) == ("taken", False, True)
        assert w.ended_as == {"b": ["left"]}
        lost = fault == "lost answer"
        await clock.finish(w.assert_rows({B: TAKEN if lost else MARKED}))
        await clock.finish(w.passes.run_once())
    else:
        assert w.ended_as == {"b": ["taken"]}
    assert w.known(B) is None
    assert w.composed == ["a"]
    assert not any(line.startswith(("say", "pass tells")) for line in w.order)
    await clock.finish(w.assert_rows({A: CARD, B: TAKEN}))


@pytest.mark.parametrize("error", [ZeroDivisionError, asyncio.CancelledError])
async def test_a_lookup_that_raises_costs_the_other_offers_nothing(
    w: World, clock: StoppedClock, monkeypatch: pytest.MonkeyPatch, error: type[BaseException]
) -> None:
    """Nor does one that somebody else cancelled, also while another question to the same reply
    is under way: only a question out of time says that its reply is stuck."""
    task = await w.busy()
    await w.offered(b)
    await w.offered(c)
    w.answers.update(b="unknown", c="unknown")
    reply = w.reply
    assert reply is not None
    real = reply.resolve
    about_c: list[asyncio.Task[steering.Status]] = []

    async def resolve(key: str) -> steering.Status:
        if key == "b":
            about_c.append(asyncio.create_task(real("c")))
            await asyncio.sleep(0)
            raise error
        return await real(key)

    monkeypatch.setattr(reply, "resolve", resolve)
    w.paused["a"].set()
    await w.spend(clock, until(lambda: reply.settled))
    w.answers.update(b=ENDED, c=ENDED)
    await w.spend(clock, task)
    monkeypatch.undo()
    assert w.composed[:2] == ["a", "c"]


async def test_a_delivery_heard_after_the_thread_moved_on_is_recorded_for_its_own_offer(
    w: World,
) -> None:
    task = await w.busy()
    await w.offered(b)
    old = w.reply
    assert old is not None
    w.answers["b"] = "unknown"
    task.cancel()
    await asyncio.wait({task})
    assert w.leaving is not None
    w.leaving.finish()
    await w.put(C)
    w.intent = OTHER
    w.paused["c"] = asyncio.Event()
    second = w.start(c)
    await until(lambda: "c" in w.up)
    await old.confirm("b")
    assert w.known(B) == ("taken", True, True)
    await w.assert_rows({B: TAKEN, C: CARD})
    w.paused["c"].set()
    await second
    await w.queue.sweep(set())
    assert w.known(B) is None


async def test_an_undecided_message_never_runs_and_its_reply_is_asked_until_it_knows(
    w: World, clock: StoppedClock
) -> None:
    task = await clock.finish(w.busy())
    await clock.finish(w.offered(b))
    w.answers["b"] = "unknown"
    reply = w.reply
    w.paused["a"].set()
    await w.spend(clock, task)
    await w.spend(clock, w.finished())
    assert w.composed == ["a"]
    assert w.ended_as == {"b": ["left"]}
    await clock.finish(w.assert_rows({A: CARD, B: MARKED}))
    ask = w.queue._shared.asks[B]
    assert ask.reply is reply
    assert await clock.finish(w.queue.ask(B, OTHER)) == "undecided"
    assert await clock.finish(w.queue.ask(A, OFFER)) == "undecided"
    assert await w.spend(clock, w.asked(B)) == "undecided"
    assert ask.reply is reply
    w.answers["b"] = ENDED
    assert await w.spend(clock, w.asked(B)) == "not_taken"
    assert ask.reply is None
    posts = w.order.count("post b")
    assert await w.spend(clock, w.asked(B)) == "not_taken"
    assert w.order.count("post b") == posts, "a definite answer is kept"
    assert await w.queue.ask(B, OTHER) == "undecided", "that was another offer"
    w.queue.forget(B, OTHER)
    assert w.known(B) == ("not_taken", False, True)
    w.queue.forget(B, OFFER)
    assert w.known(B) is None


@pytest.mark.parametrize("stuck", ["end reply", "post b"])
async def test_the_pass_is_answered_from_memory_while_the_backend_is_asked(
    w: World, clock: StoppedClock, stuck: str
) -> None:
    """The question hangs. Each answer comes at once all the same, and nobody asks twice."""
    task = await clock.finish(w.busy())
    await clock.finish(w.offered(b))
    task.cancel()
    await asyncio.wait({task})
    assert w.leaving is not None
    w.leaving.finish()
    w.slow[stuck] = "gate"
    w.answers["b"] = ENDED
    posts = w.order.count("post b")
    assert await _without_waiting(w.queue.ask(B, OFFER)) == "undecided"
    await until(lambda: w.waiting_calls)
    question = w.queue._shared.asks[B].question
    assert await _without_waiting(w.queue.ask(B, OFFER)) == "undecided"
    assert w.queue._shared.asks[B].question is question
    w.gate.set()
    await until(lambda: w.known(B) == ("not_taken", False, True))
    assert await _without_waiting(w.queue.ask(B, OFFER)) == "not_taken"
    assert w.order.count("post b") == posts + 1


async def _undecided(w: World, clock: StoppedClock, *, settled: bool) -> steering.Reply:
    """The reply of a turn that is over, which cannot say whether it took B."""
    task = await clock.finish(w.busy())
    await clock.finish(w.offered(b))
    w.answers["b"] = "unknown"
    if settled:
        w.paused["a"].set()
        await w.spend(clock, task)
    else:
        task.cancel()
        await asyncio.wait({task})
    assert w.leaving is not None and w.reply is not None
    w.leaving.finish()
    await clock.settle()
    assert w.reply.settled is settled
    return w.reply


@pytest.mark.parametrize("within_s", [None, 0])
@pytest.mark.parametrize("stuck", ["end reply", "post b"])
async def test_closing_ends_the_questions_and_starts_no_more(
    w: World, clock: StoppedClock, within_s: float | None, stuck: str
) -> None:
    reply = await _undecided(w, clock, settled=stuck == "post b")
    w.slow[stuck] = "hang"
    assert await _without_waiting(w.queue.ask(B, OFFER)) == "undecided"
    await clock.advance(0.25)  # A settled reply pauses before it asks again.
    await until(lambda: w.waiting_calls)
    await clock.finish(w.queue.close(within_s=within_s))
    assert not message_queue._running and not reply._resolving
    assert await _without_waiting(w.queue.ask(B, OFFER)) == "undecided"
    assert await clock.finish(reply.resolve("b")) == "undecided"
    await clock.settle()
    assert not message_queue._running and not reply._resolving
    assert w.waiting_calls == 1


@pytest.mark.parametrize("answer", ["processed", "unknown"])
@pytest.mark.parametrize("stuck", ["end reply", "post b"])
async def test_a_question_that_ignores_its_cancel_does_nothing_more_after_the_close(
    w: World, clock: StoppedClock, stuck: str, answer: str
) -> None:
    """It wakes when the clients are closed: no further request, and no write."""
    reply = await _undecided(w, clock, settled=stuck == "post b")
    w.slow[stuck] = "stubborn"
    await w.queue.ask(B, OFFER)
    await clock.advance(0.25)  # A settled reply pauses before it asks again.
    await until(lambda: w.waiting_calls)
    before = len(w.order)
    closing = asyncio.create_task(w.queue.close(within_s=3))
    with capture_logs() as logs:
        await clock.advance(1)
        await clock.finish(closing)
    assert [line["event"] for line in logs] == ["message_queue.calls_stuck"]
    w.answers["b"] = answer
    w.gate.set()
    await w.spend(clock, until(lambda: not (message_queue._running or reply._resolving)))
    await clock.advance(10)
    assert w.order[before:] == [stuck]
    await clock.finish(w.assert_rows({B: MARKED}))


async def test_a_post_under_way_at_the_close_is_cancelled(w: World, clock: StoppedClock) -> None:
    """Its turn is over, so nobody else waits for it."""
    task = await clock.finish(w.busy())
    await clock.finish(w.put(B))
    w.slow["post b"] = "hang"
    offer = w.offer(b)
    await until(lambda: w.waiting_calls)
    task.cancel()
    offer.cancel()
    await asyncio.wait({task, offer})
    assert w.reply is not None and not w.reply._offers["b"].done()
    await clock.finish(w.queue.close(within_s=0))
    assert w.reply._offers["b"].cancelled()
    await clock.finish(w.assert_rows({B: MARKED}))


@pytest.mark.parametrize(("within_s", "ends_after"), [(3, 4), (None, 1)])
async def test_a_close_waits_once_for_what_ignores_its_cancel(
    w: World, clock: StoppedClock, within_s: float | None, ends_after: float
) -> None:
    """The end of B's reply is slow to stop, and with a limit C's notice uses all of it."""
    await _undecided(w, clock, settled=False)
    w.slow["end reply"] = "stubborn"
    await w.queue.ask(B, OFFER)
    if within_s is not None:
        await clock.finish(w.put(C))
        w.slow["say c"] = "hang"
        w.claim(c)
        w.let_go()
    await until(lambda: w.waiting_calls == (1 if within_s is None else 2))
    closing = asyncio.create_task(w.queue.close(within_s=within_s))
    await clock.advance(ends_after - 1)
    await clock.advance(0.875)
    assert not closing.done()
    await clock.advance(0.125)
    assert closing.done()
    await closing


async def test_a_close_waits_for_a_transaction_that_is_letting_go(
    w: World, clock: StoppedClock
) -> None:
    """Its write is done. A cancel would only lose sight of its connection."""
    task = await clock.finish(w.busy())
    await clock.finish(w.offered(b))
    w.faults["record_taken"] = ["no answer"]
    assert w.reply is not None
    confirming = asyncio.create_task(w.reply.confirm("b"))
    await until(lambda: w.waiting_calls)
    closing = asyncio.create_task(w.queue.close(within_s=0))
    await clock.advance(0.875)
    assert (closing.done(), w.open) == (False, 1)
    w.gate.set()
    await clock.finish(closing)
    assert w.open == 0
    w.paused["a"].set()
    await clock.finish(asyncio.wait({task, confirming}))
    await clock.finish(w.assert_rows({B: TAKEN}))


@pytest.mark.parametrize(
    ("limits", "over_after"), [({}, 5), ({"deadline_s": 100.0}, 30)], ids=["its deadline", "timer"]
)
@pytest.mark.parametrize("ends", [True, False])
async def test_a_close_waits_for_the_transaction_of_a_thread_let_go_of_long_ago(
    w: World, clock: StoppedClock, limits: dict[str, float], over_after: float, ends: bool
) -> None:
    """Everything else about the thread is over, its token included, and only the commit still
    runs: the adapter closes its database next."""
    w.new_queue(**limits)
    task = await clock.finish(w.busy())
    await clock.finish(w.offered(b))
    w.answers["b"] = ENDED
    w.faults["release_offer"] = ["slow commit"]
    task.cancel()
    await until(lambda: w.waiting_calls)
    await clock.advance(over_after)
    assert w.leaving is not None and not w.leaving.live and no_tokens(w)
    assert (w.open, len(w.queue._shared.leavings)) == (1, 0)
    with capture_logs() as logs:
        closing = asyncio.create_task(w.queue.close(within_s=3))
        await clock.advance(0.875)
        assert not closing.done()
        if ends:
            w.gate.set()
            await clock.finish(closing)
        else:
            await clock.advance(0.125)
            assert closing.done()
    stuck = [(log["calls"], log["transactions"]) for log in logs]
    assert (w.open, stuck) == ((0, []) if ends else (1, [(1, 1)]))
    w.gate.set()
    await until(lambda: not w.open)
    await clock.finish(w.assert_rows({A: CARD, B: WAITING}))


async def test_a_close_that_is_cancelled_while_it_cuts_still_logs_what_is_stuck(
    w: World, clock: StoppedClock
) -> None:
    await _undecided(w, clock, settled=False)
    w.slow["end reply"] = "stubborn"
    await w.queue.ask(B, OFFER)
    await until(lambda: w.waiting_calls)
    with capture_logs() as logs:
        closing = asyncio.create_task(w.queue.close(within_s=3))
        await clock.advance(0.5)
        closing.cancel()
        await clock.settle()
    assert closing.cancelled()
    assert [(log["event"], log["transactions"]) for log in logs] == [
        ("message_queue.calls_stuck", 0)
    ]


async def _stays_undecided(w: World, clock: StoppedClock) -> asyncio.Task[None]:
    """B's reply is over and cannot say whether it took B; the next turn, with C, runs on."""
    task = await clock.finish(w.busy())
    await clock.finish(w.offered(b))
    w.answers["b"] = "unknown"
    await clock.finish(w.put(C))
    w.paused["c"] = asyncio.Event()
    assert w.add(c) == "added"
    w.paused["a"].set()
    await w.spend(clock, until(lambda: "c" in w.up))
    assert w.entry_of(B) == "offered"
    return task


async def test_an_offer_nobody_can_account_for_is_told_although_messages_keep_arriving(
    w: World, clock: StoppedClock
) -> None:
    """The thread never goes quiet. The queue keeps B a while, should the answer come; then
    the pass has it, and its window runs. The pass decides, and the notice has its clock
    from that moment, also when it cannot be sent at once."""
    task = await _stays_undecided(w, clock)
    await clock.finish(w.passes.run_once())
    await clock.advance(29)
    assert w.held.held(B) and "b" not in w.ended_as
    await clock.advance(1)
    assert w.ended_as == {"b": ["left"]} and not w.held.held(B)
    assert w.known(B) == (None, False, True)
    await w.spend(clock, w.passes.run_once())
    await clock.finish(w.assert_rows({B: {**MARKED, "pass_seen_at": JUST_NOW}}))
    await clock.finish(w.window_passes(B))
    w.slow["pass tells b unknown"] = "raise"
    await w.spend(clock, w.passes.run_once())
    untold = {**UNKNOWN, "shown_at": None, "body": BODY, "pass_seen_at": JUST_NOW}
    await clock.finish(w.assert_rows({B: untold}))
    del w.slow["pass tells b unknown"]
    await w.spend(clock, w.passes.run_once())
    told = [line for line in w.order if line.startswith("pass tells")]
    assert told == ["pass tells b unknown"]
    w.paused["c"].set()
    await w.spend(clock, task)
    await w.spend(clock, w.finished())
    assert w.composed == ["a", "c"] and w.ended_as == {"b": ["left"]}
    await clock.finish(w.assert_rows({A: CARD, B: UNKNOWN, C: CARD}))


async def test_an_answer_that_comes_in_time_still_gives_the_message_its_turn(
    w: World, clock: StoppedClock
) -> None:
    task = await _stays_undecided(w, clock)
    await clock.advance(29)
    w.answers["b"] = ENDED
    w.paused["b"] = asyncio.Event()
    w.paused["c"].set()
    await w.spend(clock, until(lambda: "b" in w.up))
    await clock.advance(60)  # The time it was kept is over, and changes nothing now.
    w.paused["b"].set()
    await w.spend(clock, task)
    await clock.finish(w.finished())
    assert w.composed == ["a", "c", "b"] and not w.ended_as
    await clock.finish(w.assert_rows({A: CARD, B: CARD, C: CARD}))


async def test_an_offer_let_go_of_while_it_is_cleared_is_left_to_the_pass(
    w: World, clock: StoppedClock
) -> None:
    w.new_queue(deadline_s=100.0)
    task = await _stays_undecided(w, clock)
    w.answers["b"] = ENDED
    w.faults["release_offer"] = ["gate"]
    w.paused["c"].set()
    await w.spend(clock, until(lambda: w.waiting_calls))
    await clock.advance(30)
    assert w.ended_as == {"b": ["left"]} and not w.held.held(B)
    w.gate.set()
    await clock.finish(task)
    await clock.finish(w.finished())
    assert w.composed == ["a", "c"]
    await clock.finish(w.assert_rows({A: CARD, B: WAITING, C: CARD}))
    await clock.finish(w.passes.run_once())
    await clock.finish(w.assert_rows({B: TOLD}))
    assert _once(w, "b") == 1


async def test_a_reply_that_ignores_its_cancel_does_not_keep_the_next_message_waiting(
    w: World, clock: StoppedClock
) -> None:
    """Nobody can say whether its turn took B, and the question does not even end when it is
    cancelled. C still gets its turn, and B goes to the pass like any offer left undecided.
    What the reply knew of D before that counts: D runs with C."""
    task = await clock.finish(w.busy())
    await clock.finish(w.offered(b))
    await clock.finish(w.offered(d))
    old = w.reply
    assert old is not None
    w.answers.update(b="unknown", d=ENDED)
    await clock.finish(w.put(C))
    w.paused["d c"] = asyncio.Event()
    assert w.add(c) == "added"
    w.paused["a"].set()
    await w.spend(clock, until(lambda: old.settled))
    w.slow["post b"] = "stubborn"
    await w.spend(clock, until(lambda: w.waiting_calls))
    await clock.advance(29)
    assert w.composed == ["a"]
    await clock.advance(1)
    await clock.finish(until(lambda: "d c" in w.up))
    await clock.advance(30)
    assert w.ended_as == {"b": ["left"]} and not w.held.held(B)
    w.paused["d c"].set()
    await clock.finish(task)
    await clock.finish(w.finished())
    await clock.finish(w.assert_rows({A: CARD, B: MARKED, C: CARD, D: CARD}))
    w.gate.set()
    await w.spend(clock, until(lambda: not old._resolving))


@pytest.mark.parametrize("answers_late", [False, True])
async def test_a_reply_that_is_stuck_is_waited_for_once(
    w: World, clock: StoppedClock, answers_late: bool
) -> None:
    """The next turns are short, so B is still the queue's in each later round and at the
    release: none of them waits again. An answer heard meanwhile counts."""
    task = await clock.finish(w.busy())
    await clock.finish(w.offered(b))
    old = w.reply
    assert old is not None
    w.answers["b"] = "unknown"
    e = Message(("s", "e"))
    await clock.finish(w.put(C, e.key))
    w.paused.update(c=asyncio.Event(), e=asyncio.Event())
    assert w.add(c) == "added"
    w.paused["a"].set()
    await w.spend(clock, until(lambda: old.settled))
    w.slow["post b"] = "stubborn"
    await w.spend(clock, until(lambda: w.waiting_calls))
    await clock.advance(30)
    await clock.finish(until(lambda: "c" in w.up))
    await clock.advance(1)
    assert w.add(e) == "added"
    w.paused["c"].set()
    await clock.finish(until(lambda: "e" in w.up))
    if answers_late:
        w.answers["b"] = ENDED
        w.gate.set()
        await until(lambda: not old._resolving)
    w.paused["e"].set()
    await clock.finish(task)
    await clock.finish(w.finished())
    assert w.composed == ["a", "c", "e", *["b"] * answers_late]
    assert w.ended_as == ({} if answers_late else {"b": ["left"]})
    await clock.finish(
        w.assert_rows({A: CARD, B: CARD if answers_late else MARKED, C: CARD, e.key: CARD})
    )


@pytest.mark.parametrize("stuck", ["end reply", "post b"])
async def test_a_turn_whose_end_ignores_its_cancel_does_not_keep_the_thread(
    w: World, clock: StoppedClock, stuck: str
) -> None:
    """The turn is over after its bound, and the drain waits for the call as long as for any
    question. Then C runs, and the call that never ended is found at the close."""
    task = await clock.finish(w.busy())
    await clock.finish(w.put(B, C))
    w.slow[stuck] = "stubborn"
    offer = w.offer(b)
    old = w.reply
    assert old is not None
    if stuck == "end reply":
        assert await clock.finish(offer) == "offered"
    else:
        await until(lambda: w.waiting_calls)
    w.paused["c"] = asyncio.Event()
    assert w.add(c) == "added"
    w.paused["a"].set()
    await until(lambda: w.waiting_calls and old.closed)
    await clock.advance(steering.SETTLE_S)
    await clock.finish(until(lambda: old in w.queue._shared._settling))  # By the drain.
    await clock.advance(29)
    assert w.composed == ["a"]
    await clock.advance(1)
    await clock.finish(until(lambda: "c" in w.up))
    w.paused["c"].set()
    await clock.finish(task)
    await clock.finish(w.finished())
    assert w.ended_as == {"b": ["left"]}
    await clock.finish(w.assert_rows({A: CARD, B: MARKED, C: CARD}))
    closing = asyncio.create_task(w.queue.close(within_s=0))
    with capture_logs() as logs:
        await clock.advance(1)
        await clock.finish(closing)
    assert [line["event"] for line in logs] == ["message_queue.calls_stuck"]
    before = len(w.order)
    w.gate.set()
    await until(lambda: old.settled and offer.done())
    assert w.order[before:] == [stuck], "it starts nothing more"


async def test_a_call_that_is_slow_to_end_costs_the_other_offers_nothing(
    w: World, clock: StoppedClock
) -> None:
    """The drain ends the reply itself. B's post hears the cancel at the end's own bound, and
    ends a moment later: then the reply is asked about C, which gets its turn."""
    await clock.finish(w.put(A, B))
    posts: list[asyncio.Task[Any]] = []

    async def leaves_it_open(messages: list[Message], handed: Any) -> Collection[Key]:
        assert not await w.hand_over(messages, handed)
        await w.offered(c)
        w.slow["post b"] = "slow to end"
        posts.append(w.offer(b))
        await until(lambda: w.waiting_calls)
        del w.slow["post b"]
        w.answers.update(b="unknown", c=ENDED)
        return ()

    w.instead["a"] = leaves_it_open
    task = w.start(a)
    await clock.finish(until(lambda: w.queue._shared._settling))
    await clock.advance(steering.SETTLE_S)
    await clock.advance(1)
    w.gate.set()
    await w.spend(clock, task)
    assert w.composed == ["a", "c"]
    await w.spend(clock, w.finished())
    await clock.finish(w.assert_rows({A: CARD, B: MARKED, C: CARD}))
    assert await posts[0] == "queued"


async def test_what_a_reply_knows_is_used_before_it_is_asked(w: World, clock: StoppedClock) -> None:
    """D was shown delivered, and the question about B keeps the reply busy."""
    await clock.finish(w.put(A))

    async def leaves_it_open(messages: list[Message], handed: Any) -> Collection[Key]:
        assert not await w.hand_over(messages, handed)
        await w.offered(d)
        await w.offered(b)
        assert w.reply is not None
        w.reply.received("d", delivered=True)
        w.slow["end reply"] = "hang"
        return ()

    w.instead["a"] = leaves_it_open
    task = w.start(a)
    await until(lambda: w.waiting_calls)
    await clock.settle()
    assert w.ended_as == {"d": ["taken"]}, "nobody has to wait for that"
    await w.spend(clock, task)
    await w.spend(clock, w.finished())
    await clock.finish(w.assert_rows({A: CARD, B: MARKED, D: TAKEN}))


async def test_an_offer_the_backend_received_is_held_by_the_reply_whatever_fails_then(
    w: World,
) -> None:
    """The turn's IO notes the receipt, and then its own journal write fails."""
    task = await w.busy()
    await w.put(B)
    w.slow["post b"], w.answers["b"] = "gate", OSError("the database is gone")
    offer = w.offer(b)
    await until(lambda: w.waiting_calls)
    assert w.reply is not None
    w.reply.received("b")
    w.gate.set()
    assert await offer == "offered"
    w.answers["b"] = "processed"
    w.paused["a"].set()
    await task
    await w.finished()
    await w.assert_rows({A: CARD, B: TAKEN})


async def test_an_offer_let_go_of_while_its_reply_is_asked_is_not_written_any_more(
    w: World, clock: StoppedClock
) -> None:
    task = await _stays_undecided(w, clock)
    await clock.advance(29)
    w.answers["b"] = ENDED
    w.slow["post b"] = "gate"
    w.paused["c"].set()
    await w.spend(clock, until(lambda: w.waiting_calls))
    await clock.advance(1)
    assert w.ended_as == {"b": ["left"]} and not w.held.held(B)
    w.gate.set()
    await clock.finish(task)
    await clock.finish(w.finished())
    assert w.known(B) == ("not_taken", False, True)
    await clock.finish(w.assert_rows({A: CARD, B: MARKED, C: CARD}))
    await clock.finish(w.passes.run_once())
    await clock.finish(w.passes.run_once())
    await clock.finish(w.assert_rows({B: TOLD}))
    assert w.composed == ["a", "c"] and _once(w, "b") == 1


@pytest.mark.parametrize("received", [True, False])
async def test_a_question_is_no_first_delivery_once_the_process_lost_its_messages(
    w: World, clock: StoppedClock, received: bool
) -> None:
    """Posting the same key again asks for its state only if the backend has seen it. If it
    has not, and the turn could not be ended, the turn would take the message now, which
    another process answers."""
    task = await clock.finish(w.busy())
    await clock.finish(w.put(B))
    if not received:
        w.answers["b"] = ConnectionError()
    assert await clock.finish(w.offer(b)) == ("offered" if received else "queued")
    w.owns = False
    w.slow["end reply"] = "raise"
    w.answers["b"] = "processed"
    w.paused["a"].set()
    await w.spend(clock, task)
    await w.spend(clock, w.finished())
    assert w.order.count("post b") == (2 if received else 1)
    assert w.ended_as == {"b": ["taken" if received else "left"]}
    await clock.finish(w.assert_rows({A: CARD, B: TAKEN if received else MARKED}))
    w.owns = True
    await w.spend(clock, w.asked(B))
    assert w.order.count("post b") == (2 if received else 1), "the turn may still run"
    if received:
        return
    w.slow.clear()
    w.answers["b"] = ENDED
    assert await w.spend(clock, w.asked(B)) == "not_taken"
    assert w.order.count("post b") == 2, "a turn that is over takes nothing"


@pytest.mark.parametrize("back", ["before the window", "during the question"])
async def test_no_question_delivers_a_message_whose_turn_may_still_run(
    w: World, clock: StoppedClock, back: str
) -> None:
    """The post was lost, and so was the end of the reply's turn. Then the harness can be
    reached again: asking about the message would deliver it, after its sender was told that
    nobody knows."""
    task = await clock.finish(w.busy())
    await clock.finish(w.put(B))
    w.answers["b"] = ConnectionError()
    w.slow["end reply"] = "raise"
    assert await clock.finish(w.offer(b)) == "queued"

    def reachable() -> None:
        w.slow.clear()
        w.proves_end = False
        w.answers["b"] = "processed"

    w.paused["a"].set()
    await w.spend(clock, until(lambda: w.lease is not None and not w.lease.running))
    await clock.advance(30)
    await w.spend(clock, task)
    await w.spend(clock, w.finished())
    assert w.ended_as == {"b": ["left"]}
    posts = w.order.count("post b")
    if back == "before the window":
        reachable()
    await w.spend(clock, w.passes.run_once())
    await clock.finish(w.window_passes(B))
    await clock.finish(w.passes.run_once())  # No time passes: a question pauses meanwhile.
    reachable()
    await w.spend(clock, until(lambda: not w.queue._shared.questions._tasks))
    await w.spend(clock, w.passes.run_once())
    assert w.order.count("post b") == posts == 1, "only the one that was lost"
    assert _once(w, "b") == w.order.count("pass tells b unknown") == 1
    assert w.composed == ["a"]
    await clock.finish(w.assert_rows({A: CARD, B: UNKNOWN}))


async def test_a_lost_post_to_a_turn_that_is_over_gives_the_message_its_own_turn(
    w: World, clock: StoppedClock
) -> None:
    task = await clock.finish(w.busy())
    await clock.finish(w.put(B))
    w.answers["b"] = ConnectionError()
    assert await clock.finish(w.offer(b)) == "queued"
    w.answers["b"] = ENDED
    w.paused["a"].set()
    await w.spend(clock, task)
    await w.spend(clock, w.finished())
    assert w.composed == ["a", "b"] and not w.ended_as
    await clock.finish(w.assert_rows({A: CARD, B: CARD}))


async def test_a_message_the_pass_settled_can_no_longer_be_delivered(
    w: World, clock: StoppedClock
) -> None:
    """Also not by a question that is under way when the row is decided."""
    await _undecided(w, clock, settled=False)
    assert w.reply is not None
    w.reply._received.clear()
    w.over.add(w.reply)
    assert w.reply.may_attempt("b")
    w.queue.forget(B, OFFER)
    assert not w.reply.may_attempt("b")


async def test_a_sweep_takes_the_right_to_deliver_away_too(w: World, clock: StoppedClock) -> None:
    """The pass decided the row, but never heard that its write landed, so it did not say."""
    reply = await _undecided(w, clock, settled=False)
    reply._received.clear()
    w.over.add(reply)
    await clock.finish(w.clear())
    await clock.finish(w.put(B, row=UNKNOWN))
    assert reply.may_attempt("b")
    await clock.finish(w.queue.sweep(set()))
    assert w.known(B) is None and not reply.may_attempt("b")


@pytest.mark.parametrize("ends", ["its task", "a close"])
async def test_a_log_output_that_fails_keeps_no_thread_and_no_token(
    w: World, monkeypatch: pytest.MonkeyPatch, ends: str
) -> None:
    class Broken:
        def warning(self, *_: object, **__: object) -> None:
            raise OSError("no space left")

        error = warning

    monkeypatch.setattr(message_queue, "log", Broken())
    await w.put(A)
    task = asyncio.create_task(asyncio.Event().wait())
    w.claim(a, task=task)
    if ends == "a close":
        await w.queue.close(within_s=0)
    task.cancel()
    await asyncio.wait({task})
    await asyncio.sleep(0)
    assert w.lease is not None and not w.lease.live and no_tokens(w)


async def test_a_thread_let_go_of_leaves_no_timer(w: World, clock: StoppedClock) -> None:
    task = await _stays_undecided(w, clock)
    assert w.lease is not None
    (timer,) = w.lease._timers.values()
    w.lease.abandon()
    assert timer.cancelled() and not w.lease._timers
    w.paused["c"].set()
    await w.spend(clock, asyncio.wait({task}))


@pytest.mark.parametrize(("lost_from", "sent"), [(7, 0), (8, 0), (9, 0), (10, 1), (11, 2), (12, 3)])
async def test_an_offer_refused_on_its_way_says_whether_it_was_ever_sent(
    w: World, monkeypatch: pytest.MonkeyPatch, lost_from: int, sent: int
) -> None:
    """With the turn's real IO and the real driver, to a harness that answers no post: the
    process loses its messages at each of the checks in turn."""
    monkeypatch.setattr(hosted_io, "_RESEND_AFTER_S", (0, 0))
    async with AsyncExitStack() as stack:
        harness = Harness()
        process = await Setting(harness, stack).process()
        io = process.io()
        await io.send([cast(Any, HELLO)])
        await io.replay()
        harness.unreachable = True
        monkeypatch.setattr(w, "_steer", io._steer)
        task = await w.busy()
        await w.put(B)
        w.lost_from = w.checks + lost_from
        assert await w.offer(b) == ("queued" if sent else "stopping")
        assert harness.posts.count("input") == sent
        w.paused["a"].set()
        await task
        await w.finished()


@pytest.mark.parametrize("taken_over", [False, True])
async def test_an_offer_whose_every_sign_of_delivery_was_lost_is_never_run_again(
    w: World, clock: StoppedClock, taken_over: bool
) -> None:
    """The reply answers B, but the answer to the post and the event that showed it were both
    lost here, and then the process lost its messages. Nobody can know that B was answered, so
    nobody runs it: its sender hears that it is not known."""
    task = await clock.finish(w.busy())
    await clock.finish(w.put(B))
    w.answers["b"] = ConnectionError()
    assert await clock.finish(w.offer(b)) == "queued"
    w.slow["end reply"] = "raise"
    w.owns = False
    w.paused["a"].set()
    await w.spend(clock, task)
    await w.spend(clock, w.finished())
    assert w.ended_as == {"b": ["left"]} and no_tokens(w)
    if taken_over:
        await clock.finish(_taken_over(w, B, marked=True))
        old, w.me, w.owns = w.passes, LIVE_WRITER, True
        await w.spend(clock, w.new_pass().run_once())
        assert w.order.count("pass tells b unknown") == 1
        w.me, w.owns = ME, False
        await w.spend(clock, old.run_once())
        assert w.order.count("pass tells b unknown") == 1
    else:
        w.owns = True
        await w.spend(clock, w.passes.run_once())
        await clock.finish(w.window_passes(B))
        await w.spend(clock, w.passes.run_once())
        assert w.order.count("pass tells b unknown") == 1
        await clock.finish(w.assert_rows({A: CARD, B: UNKNOWN}))
    assert w.order.count("post b") == 1 and w.composed == ["a"]


async def test_the_pass_leaves_a_message_the_queue_took_during_its_visit(
    w: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The queue's token is there from `add` until the message is settled."""
    await w.put(A)
    asked: list[Key] = []

    async def may_post(row: Owed) -> str:
        asked.append(row.key)
        await w.wait("gate")
        return "yes"

    monkeypatch.setattr(w, "may_post", may_post)
    visiting = asyncio.create_task(w.passes.run_once())
    await until(lambda: w.waiting_calls)
    w.paused["a"] = asyncio.Event()
    w.claim(a)
    w.gate.set()
    await visiting
    assert w.entry_of(A) == "waiting" and asked == [A]
    assert w.order == [], "nothing was decided or told"
    w.let_go()
    await w.finished()
    assert w.ended_as == {"a": ["failed"]}
    await w.assert_rows({A: TOLD})


async def test_a_close_without_a_limit_ends_the_calls_of_nobody_s_leaving(
    w: World, clock: StoppedClock
) -> None:
    await clock.finish(_orphan(w, A, MARKED))
    w.faults["still_offered"] = ["hang"]
    sweeping = asyncio.create_task(w.queue.sweep(set()))
    await until(lambda: w.waiting_calls)
    await clock.finish(w.queue.close())
    assert (w.open, message_queue._running) == (0, set())
    await clock.finish(sweeping)
    await clock.finish(w.queue.sweep(set()))
    assert w.order == ["still_offered a"], "none starts after the close"


async def test_one_reply_is_ended_once_for_all_who_ask(
    w: World, clock: StoppedClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    task = await _three_offers(w, clock)
    task.cancel()
    await asyncio.wait({task})
    assert w.leaving is not None
    w.leaving.finish()
    settled: list[steering.Reply] = []
    real = steering.Reply.settle

    async def settle(reply: steering.Reply) -> None:
        settled.append(reply)
        await real(reply)

    monkeypatch.setattr(steering.Reply, "settle", settle)
    w.answers.update(b=ENDED, c=ENDED, d=ENDED)
    for key in (B, C, D):
        assert await _without_waiting(w.queue.ask(key, OFFER)) == "undecided"
    await w.spend(clock, until(lambda: not w.queue._shared.questions._tasks))
    assert settled == [w.reply]
    assert [await w.queue.ask(key, OFFER) for key in (B, C, D)] == ["not_taken"] * 3


async def _without_waiting(asking: Coroutine[Any, Any, steering.Status]) -> steering.Status:
    """Its result; fails when it gives way to the loop even once."""
    try:
        asking.send(None)
    except StopIteration as done:
        return done.value
    asking.close()
    raise AssertionError("it waited")


async def test_an_offer_somebody_still_holds_cannot_be_forgotten(w: World) -> None:
    task = await w.busy()
    await w.offered(b)
    w.queue.forget(B, OFFER)
    await w.queue.sweep(set())
    assert w.known(B) == (None, False, False)
    w.answers["b"] = ENDED
    w.paused["a"].set()
    await task
    assert w.composed == ["a", "b"]


@pytest.mark.parametrize("current", [True, False])
async def test_a_reply_a_cancel_cut_off_is_settled_first_unless_it_still_runs(
    w: World, clock: StoppedClock, current: bool
) -> None:
    """The backend holds the message until its turn is ended, which settling does."""
    task = await w.busy()
    await w.offered(b)
    reply = w.reply
    assert reply is not None
    if current:
        assert await w.queue.ask(B, OFFER) == "undecided"
        assert w.queue._shared.asks[B].question is None and not reply.settled
        w.answers["b"] = ENDED
        w.paused["a"].set()
        await task
        return
    task.cancel()
    await asyncio.wait({task})
    assert w.leaving is not None
    w.leaving.finish()
    assert not reply.settled
    w.answers["b"] = ENDED
    assert await w.spend(clock, w.asked(B)) == "not_taken"
    assert reply.settled


async def test_a_drain_settles_a_reply_its_turn_left_open(w: World) -> None:
    await w.put(A)

    async def leaves_it_open(messages: list[Message], handed: Any) -> Collection[Key]:
        assert not await w.hand_over(messages, handed)
        await w.offered(b)
        w.answers["b"] = ENDED
        return ()

    w.instead["a"] = leaves_it_open
    await w.start(a)
    assert w.composed == ["a", "b"]
    await w.finished()
    await w.assert_rows({A: CARD, B: CARD})


async def test_a_hook_cuts_a_call_that_hangs_and_cancels_it(w: World, clock: StoppedClock) -> None:
    task = await clock.finish(w.busy())
    await clock.finish(w.offered(b))
    w.faults["record_taken"] = ["hang"]
    assert w.reply is not None
    confirming = asyncio.create_task(w.reply.confirm("b"))
    await until(lambda: w.waiting_calls)
    await clock.advance(4.9)
    assert (confirming.done(), w.open) == (False, 1)
    await clock.advance(0.1)
    await clock.finish(confirming)
    await until(lambda: not w.open)
    w.paused["a"].set()
    await clock.finish(task)


# Sweeping.


async def _orphan(w: World, key: Key, row: Any = MARKED, **known: Any) -> Ask[str]:
    """What is kept about an offer whose entry nobody has any more."""
    await w.put(key, row=row)
    ask = w.queue._shared.asks[key] = Ask(THREAD, None, OFFER, key, key[1], **known)
    return ask


@pytest.mark.parametrize(
    ("row", "scanned", "kept", "read"),
    [
        (MARKED, True, True, False),
        (MARKED, False, True, True),
        (WAITING, False, False, True),
        (TAKEN, False, False, True),
        ({**MARKED, "offered_intent_id": OTHER}, False, False, True),
    ],
    ids=["seen by the scan", "missed by the scan", "cleared", "taken", "another offer"],
)
async def test_a_scan_only_names_the_offers_worth_reading(
    w: World, row: Any, scanned: bool, kept: bool, read: bool
) -> None:
    await _orphan(w, A, row, result="taken")
    await w.queue.sweep({A} if scanned else set())
    assert w.order == (["still_offered a"] if read else [])
    assert (w.known(A) is not None) is kept


async def test_no_number_of_open_offers_pushes_one_out(w: World) -> None:
    shared = w.queue._shared
    keys = [("s", str(number)) for number in range(10_001)]
    for key in keys:
        shared.asks[key] = Ask(THREAD, None, OFFER, key, key[1])
    await w.queue.sweep(set(keys))
    assert len(shared.asks) == 10_001
    assert w.order == []


async def test_a_sweep_touches_no_offer_that_came_while_it_read(
    w: World, clock: StoppedClock
) -> None:
    reply = await _undecided(w, clock, settled=False)
    w.over.add(reply)
    await clock.finish(w.clear())
    await clock.finish(w.put(B, row=UNKNOWN))
    w.faults["still_offered"] = ["gate"]
    sweeping = asyncio.create_task(w.queue.sweep(set()))
    await until(lambda: w.waiting_calls)
    later = w.queue._shared.asks[B] = Ask(THREAD, reply, OFFER, B, "b")
    w.gate.set()
    await clock.finish(sweeping)
    assert w.queue._shared.asks[B] is later and reply.may_attempt("b")


@pytest.mark.parametrize("fault", ["raise", "hang"])
async def test_an_offer_whose_row_cannot_be_read_is_kept(
    w: World, clock: StoppedClock, fault: Fault
) -> None:
    await clock.finish(_orphan(w, A, WAITING))
    await clock.finish(_orphan(w, B, WAITING))
    w.faults["still_offered"] = [fault]
    sweeping = asyncio.create_task(w.queue.sweep(set()))
    if fault == "hang":
        await until(lambda: w.waiting_calls)
        await clock.advance(5)
    await clock.finish(sweeping)
    assert w.known(A) == (None, False, True)
    assert w.known(B) is None


async def test_a_scan_from_before_the_mark_drops_no_evidence(w: World) -> None:
    """The scan's snapshot is older than the offer."""
    task = await w.busy()
    old_scan: set[Key] = set()
    await w.offered(b)
    w.answers["b"] = "unknown"
    w.faults["record_taken"] = ["raise"] * 3
    assert w.reply is not None
    await w.reply.confirm("b")
    w.paused["a"].set()
    await task
    await w.finished()
    await w.queue.sweep(old_scan)
    assert w.known(B) == ("taken", False, True)
    assert await w.queue.ask(B, OFFER) == "taken"
    await w.passes.run_once()
    assert not any(line.startswith("pass tells") for line in w.order)
    await w.assert_rows({A: CARD, B: TAKEN})


async def test_a_sweep_waits_for_a_mark_that_is_still_committing(w: World) -> None:
    task = await w.busy()
    await w.put(B)
    w.faults["reserve_offer"] = ["slow commit"]
    offer = w.offer(b)
    await until(lambda: w.waiting_calls)
    task.cancel()
    await asyncio.wait({task})
    assert w.leaving is not None
    w.leaving.finish()
    assert w.known(B) == (None, False, True)
    # Its write runs on in the database although the queue gave up on it, so no candidate yet.
    await w.queue.sweep(set())
    assert "still_offered b" not in w.order
    w.queue._shared.asks[B].reserve = None  # As after a cancel that was obeyed too late.
    sweeping = asyncio.create_task(w.queue.sweep(set()))
    await wait_for_pg_blocker(
        w.sessions, blocker=w.lock_holder, work=sweeping, boundary="the sweep behind the mark"
    )
    w.gate.set()
    await sweeping
    await asyncio.wait({offer})
    assert w.known(B) == (None, False, True)
    await w.assert_rows({B: MARKED})
    assert await w.asked(B) == "not_taken"


async def test_a_sweep_never_drops_an_offer_made_while_it_read(w: World) -> None:
    """The pass settles the old offer meanwhile, and the message is offered again."""
    old = await _orphan(w, A, WAITING, result="not_taken")
    w.faults["still_offered"] = ["gate"]
    sweeping = asyncio.create_task(w.queue.sweep(set()))
    await until(lambda: w.waiting_calls)
    w.queue.forget(A, OFFER)
    new = w.queue._shared.asks[A] = Ask(THREAD, None, OTHER, A, "a")
    w.gate.set()
    await sweeping
    assert old is not new and w.queue._shared.asks == {A: new}
    assert new.revoked is False


async def test_sweeps_may_overlap_and_be_cancelled(w: World) -> None:
    await _orphan(w, A, WAITING)
    await _orphan(w, B, MARKED)
    await _orphan(w, C, WAITING)
    w.faults["still_offered"] = ["gate"]
    first = asyncio.create_task(w.queue.sweep(set()))
    await until(lambda: w.waiting_calls)
    second = asyncio.create_task(w.queue.sweep(set()))
    await second
    assert set(w.queue._shared.asks) == {B}
    first.cancel()
    await asyncio.wait({first})
    assert first.cancelled()
    await until(lambda: not w.open)
    assert set(w.queue._shared.asks) == {B}
    await w.queue.sweep(set())
    assert w.known(B) == (None, False, True)


async def test_a_round_that_cannot_see_the_thread_s_rows_drops_nothing(w: World) -> None:
    """A tenant that is out of scope for one round."""
    task = await w.busy()
    await w.offered(b)
    w.faults["record_taken"] = ["raise"] * 3
    assert w.reply is not None
    await w.reply.confirm("b")
    w.paused["a"].set()
    await task
    await w.finished()
    w.scoped = False
    await w.passes.run_once()
    assert w.order[-1] == "still_offered b"
    assert w.known(B) == ("taken", False, True)
    w.scoped = True
    await w.passes.run_once()
    assert w.known(B) is None
    await w.assert_rows({A: CARD, B: TAKEN})


# Stopping.


@pytest.mark.parametrize("stopped", [True, False])
async def test_a_process_that_may_start_nothing_adds_nothing_owns_no_thread_and_starts_no_turn(
    w: World, stopped: bool
) -> None:
    """`stopped` is a stop; otherwise its messages went to another process."""
    w.claim()
    lease = w.lease
    assert lease is not None and lease.start_turn() is True
    reply, turn = w.threads.reply(THREAD), w.threads.generation(THREAD)
    if stopped:
        w.queue.stop()
    w.owns = stopped
    assert w.queue.stopping is stopped
    assert w.add(a) == "stopping"
    assert lease.start_turn() is False
    assert w.threads.is_current(THREAD, turn) and w.threads.reply(THREAD) is reply
    assert reply is not None and not reply.closed
    w.threads.add("other")
    assert w.queue.own("other") is None
    assert no_tokens(w)
    await w.let_go()
    await w.queue.close()
    assert w.queue.own("other") is None


@pytest.fixture
def leaves(w: World) -> World:
    """A platform whose next process runs what this one leaves."""
    w.on_stop = "leave"
    w.new_queue()
    return w


async def test_a_stop_leaves_a_message_to_the_next_process_and_says_so_once(
    leaves: World,
) -> None:
    w = leaves
    await w.put(A, B, C, D)
    w.permission = {"c": "no", "d": "unknown"}
    w.claim(a, b, c, d)
    w.queue.stop()
    w.let_go()
    await w.finished()
    assert w.about("a") == ["may_post a", "hold a", "ended a left"]
    assert w.about("b") == ["may_post b", "hold b", "ended b left"]
    assert w.about("c") == ["may_post c", "ended c left"]
    assert w.about("d") == ["may_post d", "ended d left"]
    await w.assert_rows({A: WAITING, B: WAITING, C: WAITING, D: WAITING})


@pytest.mark.parametrize("stuck", ["may_post b", "hold b"])
async def test_one_hung_check_or_send_costs_only_its_own_holding_notice(
    leaves: World, clock: StoppedClock, stuck: str
) -> None:
    w = leaves
    e = Message(("s", "e"))
    rows = {A: WAITING, B: WAITING, C: WAITING, D: WAITING, e.key: WAITING}
    await clock.finish(w.put(*rows))
    w.claim(a, b, c, d, e)
    w.slow[stuck] = "hang"
    w.queue.stop()
    w.let_go()
    closing = asyncio.create_task(w.queue.close(within_s=5))
    await until(lambda: w.waiting_calls)
    await clock.settle()
    notices = sorted(line for line in w.order if line.startswith("hold"))
    assert notices == ["hold a", "hold c", "hold d", "hold e"]
    await clock.finish(w.assert_rows(rows, held={B}))
    await clock.advance(4.9)
    assert not closing.done()
    await clock.advance(0.1)
    await clock.finish(closing)
    assert w.ended_as == {name: ["left"] for name in "abcde"}
    await clock.finish(w.assert_rows(rows))


@pytest.mark.parametrize("stopping", [True, False])
@pytest.mark.parametrize(
    ("stuck", "row"), [("may_post b", WAITING), ("say b", UNTOLD), ("decide b", WAITING)]
)
async def test_one_hung_call_costs_only_its_own_failure_notice(
    w: World, clock: StoppedClock, stuck: str, row: Any, stopping: bool
) -> None:
    """The others are told before any time passes; the pass has the one that hung."""
    e = Message(("s", "e"))
    await clock.finish(w.put(A, B, C, D, e.key))
    w.claim(a, b, c, d, e)
    w.slow[stuck] = "hang"
    if stopping:
        w.queue.stop()
    w.let_go()
    told = {"a", "c", "d", "e"}
    await until(lambda: told <= {name for name, words in w.ended_as.items() if words})
    assert w.waiting_calls == 1
    rows = {A: TOLD, B: row, C: TOLD, D: TOLD, e.key: TOLD}
    await clock.finish(w.assert_rows(rows, held={B}))
    await clock.finish(w.queue.close(within_s=0))
    assert w.ended_as == {name: ["failed"] for name in told} | {"b": ["left"]}
    await clock.finish(w.assert_rows(rows))


async def test_many_leftovers_leave_the_process_its_database_connections(w: World) -> None:
    """At most four calls at once; the others wait their turn before their time starts."""
    many = [Message(("s", name)) for name in "abcdefghij"]
    await w.put(*(message.key for message in many))
    w.claim(*many)
    w.slow.update({f"decide {message.name}": "gate" for message in many})
    w.let_go()
    await until(lambda: w.waiting_calls == 4)
    w.gate.set()
    await w.finished()
    assert w.peak["decide"] == 4
    await w.assert_rows({message.key: TOLD for message in many})


async def test_many_offers_are_cleared_a_few_at_a_time(leaves: World) -> None:
    w = leaves
    task = await w.busy()
    many = [Message(("s", name)) for name in "bcdefghi"]
    for message in many:
        await w.offered(message)
        w.slow[f"release_offer {message.name}"] = "gate"
    assert w.reply is not None
    w.reply._refused.update("bcdefghi")
    w.queue.stop()
    task.cancel()
    await until(lambda: w.waiting_calls == 4)
    w.gate.set()
    await w.finished()
    assert w.peak["release_offer"] == 4
    assert [name for name in "bcdefghi" if f"hold {name}" in w.order] == list("bcdefghi")
    await w.assert_rows({message.key: WAITING for message in many})


async def test_a_message_that_waits_for_its_turn_keeps_its_time(
    w: World, clock: StoppedClock
) -> None:
    """Four decisions hang for their whole limit; the fifth starts after them, with its own."""
    e = Message(("s", "e"))
    rows = {A: WAITING, B: WAITING, C: WAITING, D: WAITING, e.key: TOLD}
    await clock.finish(w.put(*rows))
    w.claim(a, b, c, d, e)
    w.slow.update({f"decide {name}": "hang" for name in "abcd"})
    w.let_go()
    await until(lambda: w.waiting_calls == 4)
    await clock.advance(5)
    await clock.finish(w.finished())
    assert w.ended_as == {"e": ["failed"]} | {name: ["left"] for name in "abcd"}
    await clock.finish(w.assert_rows(rows))


async def test_notices_that_hang_leave_the_others_their_database_calls(w: World) -> None:
    many = [Message(("s", name)) for name in "abcdefghij"]
    await w.put(*(message.key for message in many))
    w.claim(*many)
    w.slow.update({f"say {name}": "gate" for name in "abcdefgh"})
    w.let_go()
    await until(lambda: w.ended_as == {"i": ["failed"], "j": ["failed"]})
    assert w.waiting_calls == 8
    w.gate.set()
    await w.finished()
    await w.assert_rows({message.key: TOLD for message in many})


async def test_one_offer_that_cannot_be_cleared_costs_only_its_own_notice(
    leaves: World, clock: StoppedClock
) -> None:
    """The clear of B waits; C and D, refused by the same reply, are held meanwhile."""
    w = leaves
    task = await _three_offers(w, clock)
    assert w.reply is not None
    w.reply._refused.update("bcd")
    w.slow["release_offer b"] = "gate"
    w.queue.stop()
    task.cancel()
    await until(lambda: {"hold c", "hold d"} <= set(w.order))
    assert w.waiting_calls == 1 and "may_post b" not in w.order
    await clock.finish(w.assert_rows({B: MARKED, C: WAITING, D: WAITING}, held={B}))
    w.gate.set()
    await clock.finish(w.finished())
    assert "hold b" in w.order
    await clock.finish(w.assert_rows({B: WAITING, C: WAITING, D: WAITING}))


async def test_an_offer_that_cannot_be_cleared_costs_the_others_no_holding_notice(
    leaves: World, clock: StoppedClock
) -> None:
    """What waits needs no write, so its notice waits for none, not even for a turn at one."""
    w = leaves
    task = await clock.finish(w.busy())
    stuck = [Message(("s", name)) for name in "bcef"]
    for message in stuck:
        await clock.finish(w.offered(message))
    await clock.finish(w.put(D))
    assert w.add(d) == "added"
    assert w.reply is not None
    w.reply._refused.update("bcef")
    w.faults["release_offer"] = ["hang"] * 4
    w.queue.stop()
    task.cancel()
    await until(lambda: w.waiting_calls == 4 and "hold d" in w.order)
    await clock.finish(w.queue.close(within_s=0))
    assert w.ended_as == {name: ["left"] for name in "bcdef"}
    await clock.finish(w.assert_rows({D: WAITING} | {message.key: MARKED for message in stuck}))


async def test_a_hung_holding_check_does_not_delay_the_question_to_a_reply(
    leaves: World, clock: StoppedClock
) -> None:
    w = leaves
    task = await clock.finish(w.busy())
    await clock.finish(w.offered(b))
    await clock.finish(w.put(C))
    assert w.add(c) == "added"
    w.answers["b"] = ENDED
    w.slow["may_post c"] = "hang"
    w.queue.stop()
    task.cancel()
    await until(lambda: "hold b" in w.order)
    assert w.waiting_calls
    await clock.advance(10)
    await clock.finish(w.finished())
    await clock.finish(w.assert_rows({B: WAITING, C: WAITING}))


async def test_a_holding_notice_that_hangs_ends_with_its_own_time(
    leaves: World, clock: StoppedClock
) -> None:
    w = leaves
    await clock.finish(w.put(A))
    w.claim(a)
    w.slow["hold a"] = "hang"
    w.queue.stop()
    leaving = w.let_go()
    await until(lambda: w.waiting_calls)
    await clock.advance(9.9)
    assert leaving.live
    await clock.advance(0.1)
    await clock.finish(w.finished())
    assert w.order == ["release thread", "may_post a", "ended a left"]
    await clock.finish(w.assert_rows({A: WAITING}))


async def test_a_message_its_turn_handed_over_is_not_held_at_a_stop(leaves: World) -> None:
    w = leaves
    ben = Message(B, "ben")
    await w.put(A, B)
    w.paused["a"] = asyncio.Event()
    task = w.start(a, ben)
    await until(lambda: w.up)
    w.queue.stop()
    w.paused["a"].set()
    await task
    await w.finished()
    assert w.order == ["run a", "release thread", "may_post b", "hold b", "ended b left"]
    await w.assert_rows({A: CARD, B: WAITING})


async def test_a_stop_during_the_permission_check_keeps_the_message(leaves: World) -> None:
    w = leaves
    await w.put(A)
    w.claim(a)
    w.slow["may_post a"] = "gate"
    w.let_go()
    await until(lambda: w.waiting_calls)
    w.queue.stop()
    w.gate.set()
    await w.finished()
    assert w.order == ["release thread", "may_post a", "hold a", "ended a left"]
    await w.assert_rows({A: WAITING})


async def test_a_stop_while_a_message_waits_for_its_decision_keeps_it(leaves: World) -> None:
    """Four are at their write and E waits for its turn when the queue stops: none is failed."""
    w = leaves
    e = Message(("s", "e"))
    rows = {A: WAITING, B: WAITING, C: WAITING, D: WAITING, e.key: WAITING}
    await w.put(*rows)
    w.claim(a, b, c, d, e)
    w.slow.update({f"decide {name}": "gate" for name in "abcd"})
    w.let_go()
    await until(lambda: w.waiting_calls == 4 and "may_post e" in w.order)
    w.queue.stop()
    w.gate.set()
    await w.finished()
    for name in "abcd":
        assert w.about(name) == [
            line.format(name) for line in ("may_post {}", "decide {}", "hold {}", "ended {} left")
        ]
    assert w.about("e") == ["may_post e", "hold e", "ended e left"]
    await w.assert_rows(rows)


async def test_a_stop_while_the_row_is_locked_keeps_the_message(leaves: World) -> None:
    w = leaves
    await w.put(A)
    w.claim(a)
    async with w.sessions.begin() as other:
        await other.execute(select(TABLE).with_for_update())
        w.let_go()
        await wait_for_pg_blocker(
            w.sessions, blocker=await backend(other), boundary="the decision behind the row lock"
        )
        w.queue.stop()
    await w.finished()
    assert w.about("a") == ["may_post a", "decide a", "hold a", "ended a left"]
    await w.assert_rows({A: WAITING})


async def test_a_message_decided_before_the_stop_is_told(leaves: World) -> None:
    """Its write is done and commits after the stop: no other process runs it any more."""
    w = leaves
    await w.put(A)
    w.claim(a)
    w.faults["decide"] = ["slow commit"]
    w.let_go()
    await until(lambda: w.waiting_calls)
    w.queue.stop()
    w.gate.set()
    await w.finished()
    assert w.about("a") == ["may_post a", "decide a", "say a", "confirm a", "ended a failed"]
    await w.assert_rows({A: TOLD})


@pytest.mark.parametrize("during", ["the drain", "the write"])
async def test_a_stop_does_not_keep_a_message_that_belongs_to_no_turn(
    leaves: World, monkeypatch: pytest.MonkeyPatch, during: str
) -> None:
    w = leaves
    await w.put(A)
    w.dropped.add("a")
    w.faults["decide"] = ["raise", "gate"]
    compose = w.compose

    def stops(messages: list[Message]) -> list[list[Message]]:
        w.queue.stop()
        return compose(messages)

    if during == "the drain":
        monkeypatch.setattr(w, "compose", stops)
    task = w.start(a)
    await until(lambda: w.waiting_calls)
    w.queue.stop()
    w.gate.set()
    await task
    await w.finished()
    assert w.about("a") == ["decide a", "decide a", "ended a dropped"]
    await w.assert_rows({A: REFUSED})


@pytest.mark.parametrize("ended_by", ["the drain", "the leaving"])
async def test_a_message_in_no_turn_that_is_somebody_elses_is_lost(w: World, ended_by: str) -> None:
    """Its row is gone, so nothing was ended here."""
    w.dropped.add("a")
    w.faults["decide"] = ["raise"] if ended_by == "the leaving" else []
    await w.start(a)
    await w.finished()
    assert w.ended_as == {"a": ["lost"]}


@pytest.mark.parametrize(
    ("permission", "row", "order"),
    [
        ("yes", TOLD, ["decide a", "say a", "confirm a", "ended a failed"]),
        ("no", REFUSED, ["decide a", "ended a refused"]),
        ("unknown", WAITING, ["ended a left"]),
    ],
)
async def test_a_stop_ends_a_message_where_nothing_runs_it_later(
    w: World, permission: Any, row: Any, order: list[str]
) -> None:
    await w.put(A)
    w.permission = {"a": permission}
    w.claim(a)
    w.queue.stop()
    w.let_go()
    await w.finished()
    assert w.order == ["release thread", "may_post a", *order]
    await w.assert_rows({A: row})


async def test_a_caller_with_nothing_to_say_ends_its_messages_silently(w: World) -> None:
    await w.put(A)
    w.claim(a)
    w.let_go(say=None)
    await w.finished()
    assert w.order == ["release thread", "decide a", "ended a refused"]
    await w.assert_rows({A: REFUSED})


async def _three_offers(w: World, clock: StoppedClock) -> asyncio.Task[None]:
    """A turn that holds B, C and D, and is then cancelled, so its reply never settled."""
    task = await clock.finish(w.busy())
    for message in (b, c, d):
        await clock.finish(w.offered(message))
    return task


async def test_a_stop_settles_what_is_known_before_it_asks_anybody(
    leaves: World, clock: StoppedClock
) -> None:
    """A refused offer is held and a taken one recorded, although its first record failed,
    while the lookup of a third one never returns."""
    w = leaves
    task = await _three_offers(w, clock)
    reply = w.reply
    assert reply is not None
    w.faults["record_taken"] = ["raise"]
    await clock.finish(reply.confirm("b"))
    reply._refused.add("c")
    w.slow["end reply"] = "hang"
    ordinary = Message(("s", "e"))
    await clock.finish(w.put(ordinary.key))
    assert w.add(ordinary) == "added"
    w.queue.stop()
    task.cancel()
    await until(lambda: {"ended c left", "ended e left", "ended b taken"} <= set(w.order))
    assert w.waiting_calls
    before = w.order.index("release thread")
    after = w.order[before + 1 :]
    assert [line for line in after if "b" in line.split()] == ["record_taken b", "ended b taken"]
    assert w.about("c")[-4:] == ["release_offer c", "may_post c", "hold c", "ended c left"]
    assert w.about("e") == ["may_post e", "hold e", "ended e left"]
    await clock.finish(
        w.assert_rows({B: TAKEN, C: WAITING, D: MARKED, ordinary.key: WAITING}, held={D})
    )
    await clock.advance(10)
    await clock.finish(w.finished())
    assert w.ended_as == {"b": ["taken"], "c": ["left"], "d": ["left"], "e": ["left"]}
    assert w.known(D) == (None, False, True)


async def test_answers_that_came_before_the_bound_are_used(
    leaves: World, clock: StoppedClock
) -> None:
    """One reply is settled once, for all its offers; C's ask hangs."""
    w = leaves
    task = await _three_offers(w, clock)
    settled: list[steering.Reply] = []
    real = steering.Reply.settle

    async def settle(reply: steering.Reply) -> None:
        settled.append(reply)
        await real(reply)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(steering.Reply, "settle", settle)
        w.answers.update(b=ENDED, c="unknown", d=ENDED)
        w.slow["post c"] = "hang"
        w.queue.stop()
        task.cancel()
        await w.spend(clock, until(lambda: w.waiting_calls))
        await clock.advance(10)
        await w.spend(clock, w.finished())
    assert settled == [w.reply]
    assert w.ended_as == {"b": ["left"], "c": ["left"], "d": ["left"]}
    assert [line for line in w.order if line.startswith(("hold", "release_offer"))] == [
        "release_offer b",
        "hold b",
    ]
    await clock.finish(w.assert_rows({B: WAITING, C: MARKED, D: MARKED}))


async def test_messages_that_wait_are_held_before_any_lookup_is_waited_for(
    leaves: World, clock: StoppedClock
) -> None:
    w = leaves
    task = await _three_offers(w, clock)
    w.slow["end reply"] = "hang"
    late = Message(("s", "e"))
    await clock.finish(w.put(late.key))
    assert w.add(late) == "added"
    w.queue.stop()
    task.cancel()
    await until(lambda: "hold e" in w.order)
    assert w.waiting_calls
    assert w.order[-3:] == ["release thread", "may_post e", "hold e"]
    # The lookup's own bound and the queue's are due in the same step; it ends all the same.
    await clock.advance(10)
    await clock.finish(w.finished())
    assert not message_queue._running


async def test_a_call_with_a_time_out_of_its_own_is_cancelled_all_the_same(
    clock: StoppedClock,
) -> None:
    """Both are due in one step, the queue's first. The call's own has then asked for a cancel
    that it will take back, so the queue may not count that one as its own."""
    calls = message_queue._Calls(set())

    async def lookup() -> None:
        with suppress(TimeoutError):
            async with asyncio.timeout(10):
                await asyncio.Event().wait()
        await asyncio.Event().wait()  # It goes on with its next question.

    waiting = asyncio.create_task(calls.within(9.9, lookup()))
    await clock.advance(10)
    with pytest.raises(TimeoutError):
        await clock.finish(waiting)
    await clock.settle()
    assert not message_queue._running


async def test_nothing_is_decided_or_said_after_the_cut_off(w: World, clock: StoppedClock) -> None:
    await clock.finish(w.put(A))
    w.new_queue(deadline_s=100.0)
    w.claim(a)
    w.faults["decide"] = ["gate"]
    w.let_go()
    await until(lambda: w.waiting_calls)
    await clock.advance(30)
    await until(lambda: not w.open)
    w.gate.set()
    await clock.settle()
    assert w.order == ["release thread", "may_post a", "decide a", "ended a left"]
    await clock.finish(w.assert_rows({A: WAITING}))


async def test_a_holding_notice_is_not_sent_after_the_cut_off(
    leaves: World, clock: StoppedClock
) -> None:
    """The adapter's hold is stuck in its own write and ignores its cancel; it reads `live`
    before it sends."""
    w = leaves
    await clock.finish(w.put(A))
    w.new_queue(say_s=100.0)
    w.claim(a)
    w.queue.stop()
    sent: list[str] = []

    async def hold(_message: Message) -> None:
        await w.wait("stubborn")
        assert w.leaving is not None
        if w.leaving.live:
            sent.append("held")

    w.let_go(hold=hold)
    await until(lambda: w.waiting_calls)
    await clock.advance(30)
    assert no_tokens(w)
    w.gate.set()
    await until(lambda: not message_queue._running)
    assert sent == []


async def test_closing_lets_go_of_every_thread_and_waits_for_what_is_being_ended(
    w: World, clock: StoppedClock
) -> None:
    task = await clock.finish(w.busy())
    await clock.finish(w.put(B, C))
    assert w.add(b) == "added"
    w.threads.add("other")
    other = w.queue.own("other")
    assert other is not None
    with w.held.hold(C):
        assert w.queue.add("other", c) == "added"
    w.slow["say c"] = "hang"
    leaving = other.release(say=w.say)
    await until(lambda: w.waiting_calls)
    closing = asyncio.create_task(w.queue.close())
    await clock.settle()
    assert w.queue.stopping
    assert w.ended_as == {"b": ["left"]}, "a lease still live is let go of at once"
    assert not closing.done() and leaving.live
    await clock.advance(10)
    await clock.finish(closing)
    w.paused["a"].set()
    await clock.finish(task)
    await clock.finish(w.assert_rows({A: CARD, B: WAITING, C: UNTOLD}))


def _quiet(w: World) -> bool:
    return not (message_queue._running or w.queue._shared.leavings or w.queue._shared.leases)


@pytest.mark.parametrize(
    ("stuck", "on_stop", "row"),
    [
        ("say a", "fail", UNTOLD),
        ("may_post a", "fail", WAITING),
        ("hold a", "leave", WAITING),
        ("may_post a", "leave", WAITING),
    ],
)
async def test_a_close_with_a_time_limit_cuts_what_hangs(
    w: World, clock: StoppedClock, stuck: str, on_stop: Any, row: Any
) -> None:
    """The next process finishes the row: it tells a decided one, and tells or runs a waiting
    one. Here nothing is sent once the time is up."""
    w.on_stop = on_stop
    w.new_queue()
    await clock.finish(w.put(A))
    w.claim(a)
    w.queue.stop()
    w.slow[stuck] = "hang"
    leaving = w.let_go()
    await until(lambda: w.waiting_calls)
    closing = asyncio.create_task(w.queue.close(within_s=3))
    await clock.advance(2.9)
    assert (closing.done(), w.held.held(A)) == (False, True)
    await clock.advance(0.1)
    await clock.finish(closing)
    assert not leaving.live
    assert _quiet(w)
    assert no_tokens(w)
    assert w.ended_as == {"a": ["left"]}
    order = list(w.order)
    w.slow.clear()
    w.gate.set()
    await clock.advance(60)
    assert w.order == order
    assert not [line for line in order if line.startswith(("say", "hold"))]
    await clock.finish(w.assert_rows({A: row}))


async def test_a_close_with_a_time_limit_leaves_alone_what_ends_in_time(w: World) -> None:
    await w.put(A)
    w.claim(a)
    w.slow["say a"] = "gate"
    w.let_go()
    await until(lambda: w.waiting_calls)
    closing = asyncio.create_task(w.queue.close(within_s=1000))
    await asyncio.sleep(0)
    w.gate.set()
    await closing
    assert w.order[-3:] == ["say a", "confirm a", "ended a failed"]
    assert _quiet(w) and no_tokens(w)
    await w.assert_rows({A: TOLD})


async def test_closing_twice_ends_at_the_first_limit(w: World, clock: StoppedClock) -> None:
    await clock.finish(w.put(A))
    w.claim(a)
    w.slow["say a"] = "hang"
    w.let_go()
    await until(lambda: w.waiting_calls)
    patient = asyncio.create_task(w.queue.close(within_s=20))
    hasty = asyncio.create_task(w.queue.close(within_s=3))
    await clock.advance(3)
    await clock.finish(hasty)
    await clock.finish(patient)
    await clock.finish(w.queue.close(within_s=3))
    assert w.ended_as == {"a": ["left"]}
    assert _quiet(w) and no_tokens(w)
    await clock.finish(w.assert_rows({A: UNTOLD}))


@pytest.mark.parametrize("within_s", [None, 20])
async def test_a_cancelled_close_cuts_only_when_it_has_a_limit(
    w: World, clock: StoppedClock, within_s: float | None
) -> None:
    await clock.finish(w.put(A))
    w.claim(a)
    w.slow["say a"] = "gate"
    leaving = w.let_go()
    await until(lambda: w.waiting_calls)
    closing = asyncio.create_task(w.queue.close(within_s=within_s))
    await clock.settle()
    closing.cancel()
    await asyncio.wait({closing})
    assert closing.cancelled()
    assert leaving.live is (within_s is None)
    assert _quiet(w) is (within_s is not None)
    w.gate.set()
    await clock.finish(w.finished())
    assert w.ended_as == {"a": ["failed" if within_s is None else "left"]}
    assert no_tokens(w)
    await clock.finish(w.assert_rows({A: TOLD if within_s is None else UNTOLD}))


async def test_a_limited_close_returns_once_its_store_calls_rolled_back(w: World) -> None:
    """The adapter closes its database soon after."""
    task = await w.busy()
    await w.offered(b)
    assert w.reply is not None
    w.reply._refused.add("b")
    w.faults["release_offer"] = ["gate"]
    task.cancel()
    await until(lambda: w.waiting_calls)
    assert w.open == 1
    await w.queue.close(within_s=0)
    assert w.open == 0
    assert no_tokens(w)
    assert w.ended_as == {"b": ["left"]}
    await w.assert_rows({A: CARD, B: MARKED})


@pytest.mark.parametrize(
    ("call", "waits", "row"), [("decide a", False, WAITING), ("say a", True, UNTOLD)]
)
async def test_a_call_that_ignores_its_cancel_cannot_hold_up_a_limited_close(
    w: World, clock: StoppedClock, call: str, waits: bool, row: Any
) -> None:
    """It gets one second to end. A decision that wakes later finds that nobody wants it; a
    notice sent all the same is not confirmed. The pass's `end` lets go of its write itself."""
    await clock.finish(w.put(A))
    w.claim(a)
    if call == "say a":
        w.slow[call] = "stubborn"
    else:
        w.faults["decide"] = ["stubborn"]
    w.let_go()
    await until(lambda: w.waiting_calls)
    closing = asyncio.create_task(w.queue.close(within_s=3))
    await clock.advance(3)
    assert no_tokens(w) and w.ended_as == {"a": ["left"]}
    await clock.advance(0.9)
    assert closing.done() is not waits
    await clock.advance(0.1)
    await clock.finish(closing)
    w.gate.set()
    await until(lambda: not (w.open or message_queue._running))
    assert "confirm a" not in w.order
    assert w.ended_as == {"a": ["left"]}
    await clock.finish(w.assert_rows({A: row}))


@pytest.mark.parametrize(("ends", "calls"), [(True, 0), (False, 1)])
async def test_the_pass_waits_for_a_decision_the_queue_called_off(
    w: World, clock: StoppedClock, ends: bool, calls: int
) -> None:
    """The adapter closes its database next, so the pass waits for the rollback or counts it."""
    await clock.finish(w.put(A))
    w.claim(a)
    w.faults["decide"] = ["stubborn"]
    w.let_go()
    await until(lambda: w.waiting_calls)
    await clock.finish(w.queue.close(within_s=0))
    assert w.open == 1
    closing = asyncio.create_task(w.passes.close(within_s=3))
    await clock.settle()
    assert not closing.done()
    if ends:
        w.gate.set()
    else:
        await clock.advance(3)
    assert await clock.finish(closing) == Abandoned(unrecorded=0, rows=0, calls=calls)
    assert w.open == calls
    w.gate.set()
    await until(lambda: not w.open)
    await clock.finish(w.assert_rows({A: WAITING}))


async def test_the_pass_closes_after_the_confirmation_a_leaving_started(w: World) -> None:
    await w.put(A)
    w.claim(a)
    w.faults["confirm"] = ["gate"]
    leaving = w.let_go()
    await until(lambda: w.waiting_calls)
    leaving.finish()
    await w.queue.close()
    assert w.held.held(A), "the confirmation has a token of its own"
    closing = asyncio.create_task(w.passes.close())
    for _ in range(20):
        await asyncio.sleep(0)
    assert not closing.done()
    w.gate.set()
    await closing
    assert w.order == ["release thread", "may_post a", "decide a", "say a"] + [
        "confirm a",
        "ended a left",
    ]
    await w.assert_rows({A: TOLD})


@pytest.mark.parametrize("hand_over", ["committed", "rolled back", "lost answer"])
async def test_a_live_failure_takes_the_messages_from_the_turn_in_one_step(
    w: World, hand_over: str
) -> None:
    """The turn is cancelled while the failure is told: it is told once, by its new owner,
    whatever came of the write that gave the card its messages. Without `handed` in that step
    the release would take the messages and tell them too."""
    await w.put(A)

    async def fails_live(messages: list[Message], handed: Any) -> Collection[Key]:
        async def say(wording: str) -> bool:
            await w.wait("gate")
            w.order.append(f"live {wording}")
            return True

        commit_raised = False
        try:
            async with w.sessions.begin() as session:
                assert not await decide_at_card(session, ROWS, [A], me=ME, intent_id=OFFER)
                if hand_over == "rolled back":
                    raise DatabaseDown
            if hand_over == "lost answer":
                raise DatabaseDown
        except DatabaseDown:
            commit_raised = True
        await w.assert_rows({A: WAITING if hand_over == "rolled back" else CARD}, held={A})
        failure = start_live_failure(
            w,
            w.passes,
            [A],
            say=say,
            commit_raised=commit_raised,
            deadline_s=NEVER_S,
            say_s=NEVER_S,
        )
        handed([A])
        assert w.held.held(A)
        await asyncio.shield(failure)
        return ()

    w.instead["a"] = fails_live
    task = w.start(a)
    await until(lambda: w.waiting_calls)
    task.cancel()
    await asyncio.wait({task})
    assert w.leaving is not None
    await w.leaving
    assert w.held.held(A)
    w.gate.set()
    await until(lambda: no_tokens(w))
    assert w.order == ["run a", "release thread", "live failed", "confirm a"]
    handed_over = {} if hand_over == "rolled back" else {"intent_id": OFFER}
    await w.assert_rows({A: {**TOLD, **handed_over}})


async def test_a_stuck_row_that_wakes_after_the_close_replays_nothing(
    w: World, clock: StoppedClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    w.replays = True
    w._watch(monkeypatch, message_endings, "still_waiting")
    w.faults["still_waiting"] = ["gate"]
    await clock.finish(w.put(A))
    running = asyncio.create_task(w.passes.run_once())
    await until(lambda: w.waiting_calls)
    await clock.advance(60)
    await clock.finish(running)
    w.passes.freeze()
    await clock.finish(w.queue.close())
    await clock.finish(w.passes.close())
    w.gate.set()
    await until(lambda: no_tokens(w))
    assert not w.passes._joined
    assert w.order == ["still_waiting a"]


# Faults on the way of an offer.


@pytest.mark.parametrize(("owned", "posted"), [(True, []), (False, ["b"])])
async def test_only_a_queue_s_reply_drops_a_post_that_has_not_begun(
    owned: bool, posted: list[str]
) -> None:
    """The reply ends between the last look and the first step of the task that posts. A reply
    that no queue owns posts all the same, as it always did, and its receipt is kept."""
    posts: list[str] = []

    async def steer(_text: str, key: str, _media: object) -> str:
        posts.append(key)
        return "processed"

    async def end() -> None: ...

    reply = steering.begin()
    assert steering.bind("ann", "s") is reply
    reply.keeps_record = owned
    reply.open("s", steer, end)
    assert reply.offer("ann", "more", "b") is not None
    await asyncio.sleep(0)
    await steering.settle(reply)
    assert posts == posted
    assert steering.take_processed("b") is not owned


async def test_an_offer_cancelled_before_its_first_step_was_surely_not_sent() -> None:
    """Its text and files are ready, its post has not begun: no question makes up for it."""
    posts: list[str] = []

    async def steer(_text: str, key: str, _media: object) -> str:
        posts.append(key)
        return "processed"

    async def end() -> None: ...

    reply = steering.begin()
    assert steering.bind("ann", "s") is reply
    reply.keeps_record = True
    reply.open("s", steer, end)
    offer = reply.offer("ann", "more", "b")
    assert offer is not None
    await asyncio.sleep(0)
    offer.cancel()
    await steering.settle(reply)
    assert await reply.resolve("b") == "not_taken"
    assert posts == [] and not reply.was_posted("b")


async def test_a_later_batch_runs_although_an_offer_cannot_be_cleared(w: World) -> None:
    """The second look reads the kept answer, not the reply it let go."""
    task = await w.busy()
    await w.offered(b)
    w.answers["b"] = ENDED
    await w.put(C)
    assert w.add(c) == "added"
    w.faults["release_offer"] = ["raise"]
    w.paused["c"] = asyncio.Event()
    w.paused["a"].set()
    await until(lambda: "c" in w.up)
    assert (w.entry_of(B), w.known(B)) == ("offered", ("not_taken", False, True))
    asked = w.order.count("post b")
    w.paused["c"].set()
    await task
    assert w.composed == ["a", "c", "b"]
    assert w.order.count("post b") == asked
    await w.finished()
    await w.assert_rows({A: CARD, B: CARD, C: CARD})


@pytest.mark.parametrize("ends", ["abandoned", "released"])
async def test_a_file_still_loading_when_the_thread_is_let_go_is_never_posted(
    w: World, ends: str
) -> None:
    """The mark is there, so only the reply can stop this post."""
    task = await w.busy()
    await w.put(B)
    loading, loaded = asyncio.Event(), asyncio.Event()

    async def load() -> steering.Attached:
        loading.set()
        await loaded.wait()
        return steering.Attached("more")

    offer = w.offer(b, load)
    await loading.wait()
    assert w.lease is not None and w.reply is not None
    if ends == "abandoned":
        w.lease.abandon()
    else:
        w.let_go().finish()
    assert no_tokens(w)
    loaded.set()
    assert await offer == "queued"
    assert "post b" not in w.order
    await w.assert_rows({B: MARKED})
    assert await w.asked(B) == "not_taken"
    w.paused["a"].set()
    await task


@pytest.mark.parametrize("waits_in", ["the mark", "the mark's commit", "the load"])
@pytest.mark.parametrize(("on_stop", "row"), [("leave", WAITING), ("fail", TOLD)])
async def test_an_offer_is_not_sent_once_the_queue_stops(
    w: World, waits_in: str, on_stop: Any, row: Any
) -> None:
    """The turn runs on, so only the stop itself can keep this message from its reply."""
    w.on_stop = on_stop
    w.new_queue()
    task = await w.busy()
    await w.put(B)
    if waits_in != "the load":
        w.faults["reserve_offer"] = ["gate" if waits_in == "the mark" else "slow commit"]

    loads: list[str] = []

    async def load() -> steering.Attached:
        loads.append("b")
        if waits_in == "the load":
            await w.wait("gate")
        return steering.Attached("more")

    offer = w.offer(b, load)
    await until(lambda: w.waiting_calls)
    w.queue.stop()
    w.gate.set()
    assert await offer == "stopping"
    assert loads == (["b"] if waits_in == "the load" else [])
    assert w.entry_of(B) == "offered"
    marked = waits_in != "the mark"  # A mark is not written after the stop either.
    await w.assert_rows({B: MARKED if marked else WAITING}, held={B})
    w.paused["a"].set()
    await task
    await w.finished()
    assert not [line for line in w.order if line.startswith("post")]
    assert w.ended_as == {"b": ["left" if on_stop == "leave" else "failed"]}
    assert no_tokens(w)
    assert w.known(B) is None
    await w.assert_rows({A: CARD, B: row})


async def test_one_late_heartbeat_at_any_check_loses_no_message_and_runs_none_twice(
    w: World,
) -> None:
    """The check is asked several times in one step, and may say no once in between: the turn
    it kept from starting runs next, or its sender is told."""
    ben = Message(B, "ben")
    ran: list[int] = []
    for number in range(1, 100):
        await w.clear()
        await w.put(A, B)
        w.order.clear()
        w.ended_as.clear()
        w.new_queue()
        w.claim(a, ben)
        w.checks, w.refused_check = 0, number
        assert w.lease is not None
        try:
            await w.lease.drain(compose=w.compose, run=w.run)
        finally:
            w.let_go()
        await w.finished()
        turns = [line for line in w.order if line.startswith("run")]
        assert turns == ["run a", "run b"][: len(turns)]
        left = "ab"[len(turns) :]
        assert w.ended_as == {name: ["failed"] for name in left}
        await w.assert_rows({key: TOLD if key[1] in left else CARD for key in (A, B)})
        ran.append(len(turns))
        if w.checks < number:
            break
    assert ran[-1] == 2 and ran.count(2) > 1 and {0, 1} <= set(ran)


async def test_an_offer_made_in_the_step_of_a_stop_marks_nothing(w: World) -> None:
    """The stop comes before the offer's own task has begun."""
    task = await w.busy()
    await w.put(B)
    assert w.add(b) == "added" and w.reply is not None
    offer = w.reply.offer("ann", "more", "b")
    w.queue.stop()
    assert offer is not None and await offer is None
    assert w.entry_of(B) == "waiting" and "reserve_offer b" not in w.order
    w.paused["a"].set()
    await task


@pytest.mark.parametrize("taken_over", [True, False])
@pytest.mark.parametrize("on_stop", ["leave", "fail"])
@pytest.mark.parametrize("during", ["the lookup", "the row lock", "the load"])
async def test_an_offer_is_not_sent_once_the_process_may_have_lost_its_messages(
    w: World, during: str, on_stop: Any, taken_over: bool
) -> None:
    """Nobody called `stop`. Either another process has the messages now, and this one says
    nothing; or only this process's own heartbeat was late, and nobody took anything. Then
    the refused message is still this queue's: with "fail" its sender is told here."""
    w.on_stop = on_stop
    w.new_queue()
    task = await w.busy()
    await w.put(B)
    loads: list[str] = []
    if during == "the lookup":
        w.slow["lookup"] = "gate"

    async def load() -> steering.Attached:
        loads.append("b")
        if during == "the load":
            await w.wait("gate")
        return steering.Attached("more")

    if during == "the row lock":
        async with w.sessions.begin() as other:
            await other.execute(select(TABLE).where(TABLE.c.id == "b").with_for_update())
            offer = w.offer(b, load)
            await wait_for_pg_blocker(
                w.sessions, blocker=await backend(other), boundary="the mark behind the row lock"
            )
            w.owns = False
    else:
        offer = w.offer(b, load)
        await until(lambda: w.waiting_calls)
        w.owns = False
        w.gate.set()
    assert await offer == "stopping"
    assert ("reserve_offer b" in w.order) is (during != "the lookup")
    assert w.posting == [] and loads == (["b"] if during == "the load" else [])
    await w.assert_rows({B: MARKED if during == "the load" else WAITING}, held={B})
    if taken_over:
        await _taken_over(w, B, marked=during == "the load")
    w.paused["a"].set()
    await task
    await w.finished()
    assert no_tokens(w) and w.posting == [] and w.composed == ["a"]
    told = on_stop == "fail" and not taken_over
    assert [line for line in w.order if line in ("say b", "hold b")] == (["say b"] if told else [])
    if not taken_over:
        assert w.ended_as == {"b": ["failed" if told else "left"]}
        await w.assert_rows({A: CARD, B: TOLD if told else WAITING})


async def test_an_offer_on_its_way_when_the_process_lost_its_messages_is_not_called_unsent(
    w: World, clock: StoppedClock
) -> None:
    """Its answer was lost, so nobody knows whether the reply has it."""
    task = await clock.finish(w.busy())
    await clock.finish(w.put(B))
    w.slow["post b"] = "gate"
    w.answers["b"] = ConnectionError()
    offer = w.offer(b)
    await until(lambda: w.waiting_calls)
    w.owns = False
    w.gate.set()
    assert await clock.finish(offer) == "queued"
    await clock.finish(w.assert_rows({B: MARKED}, held={B}))
    w.paused["a"].set()
    await w.spend(clock, task)


async def _taken_over(w: World, key: Key, *, marked: bool) -> None:
    """This process counts as dead, and the next one takes its message, as its pass does: one
    that was marked for an offer it cannot run, only decide."""
    async with w.sessions.begin() as session:
        await session.execute(
            text(
                "UPDATE message_workers SET last_seen_at = clock_timestamp() - interval '1 hour'"
                " WHERE owner_key = :me"
            ),
            {"me": ME},
        )
        if marked:
            assert not await take_over(session, ROWS, [key], me=LIVE_WRITER, owner=ME)
        take = uncertain if marked else take_over
        assert await take(session, ROWS, [key], me=LIVE_WRITER, owner=ME) == [key]


async def test_a_process_that_loses_its_messages_during_the_check_sends_no_holding_notice(
    leaves: World,
) -> None:
    w = leaves
    await w.put(B)
    w.slow["may_post b"] = "gate"
    w.claim(b)
    w.let_go()
    await until(lambda: w.waiting_calls)
    w.owns = False
    w.gate.set()
    await w.finished()
    assert w.order == ["release thread", "may_post b", "ended b left"]
    await w.assert_rows({B: WAITING})


async def test_a_process_that_lost_its_messages_starts_nothing_and_tells_nobody(
    leaves: World,
) -> None:
    """No second turn, no message taken in, no resume, and no holding notice."""
    w = leaves
    ben = Message(B, "ben")
    await w.put(A, B, C)
    w.paused["a"] = asyncio.Event()
    task = w.start(a, ben)
    await until(lambda: w.up)
    w.owns = False
    assert w.add(c) == "stopping"
    w.paused["a"].set()
    await task
    await w.finished()
    assert w.order == ["run a", "release thread", "ended b left"]
    resumed: list[Message] = []
    w.owns = True
    w.claim(c)
    w.owns = False
    w.let_go(resume=resumed.append)
    await w.finished()
    assert resumed == [] and w.ended_as["c"] == ["left"]
    assert no_tokens(w)
    await w.assert_rows({A: CARD, B: WAITING, C: WAITING})


@pytest.mark.parametrize("part", ["the caller", "the offer's task"])
async def test_a_stop_in_any_step_of_an_offer_sends_nothing_new(
    leaves: World, monkeypatch: pytest.MonkeyPatch, part: str
) -> None:
    """Also between the last check and the task that posts. A post that began is not
    called back, and only then is the backend asked about it."""
    w = leaves
    tasks: list[At[Any]] = []
    real = steering.Reply._post

    async def post(*args: Any) -> Any:
        tasks.append(At(real(*args), step, w.queue.stop))
        return await tasks[-1]

    if part == "the offer's task":
        # patch-ok: passes the call through, and stops the queue between two of its steps.
        monkeypatch.setattr(steering.Reply, "_post", post)
    sent: list[bool] = []
    loading: list[bool] = []
    for step in range(1, 100):
        await w.clear()
        w.new_queue()
        w.order.clear()
        w.ended_as.clear()
        w.up.clear()
        w.answers.clear()
        w.posting.clear()
        task = await w.busy()
        await w.put(B)
        assert w.add(b) == "added"

        async def load() -> steering.Attached:
            loading.append(w.queue.stopping)
            await asyncio.sleep(0)
            return steering.Attached("more")

        offering = w.queue.offer_for_answer(
            THREAD, "ann", "more", "b", answer=w.who_answers, load=load
        )
        if part == "the caller":
            await (offer := At(offering, step, w.queue.stop))
        else:
            await offering
            offer = tasks[-1]
        assert not any(loading), "its files were read for nothing"
        assert not any(w.posting), "it began after the stop"
        sent.append(bool(w.posting))
        w.answers["b"] = "processed"
        w.paused["a"].set()
        await task
        await w.finished()
        assert w.ended_as == {"b": ["taken" if w.posting else "left"]}
        assert no_tokens(w)
        await w.assert_rows({A: CARD, B: TAKEN if w.posting else WAITING})
        if offer.suspended < step:
            break
    assert sent == sorted(sent)
    assert (sent[0], sent[-1]) == (False, True)


async def test_an_offer_posted_before_a_stop_keeps_its_mark(leaves: World) -> None:
    w = leaves
    task = await w.busy()
    await w.put(B)
    w.slow["post b"] = "gate"
    offer = w.offer(b)
    await until(lambda: w.waiting_calls)
    w.queue.stop()
    await w.assert_rows({B: MARKED}, held={B})
    w.gate.set()
    assert await offer == "offered"
    w.answers["b"] = "processed"
    w.paused["a"].set()
    await task
    await w.finished()
    assert w.ended_as == {"b": ["taken"]}
    await w.assert_rows({A: CARD, B: TAKEN})


async def test_a_second_turn_under_the_same_claim_takes_its_own_offers(w: World) -> None:
    """A continuation: the caller runs it after a turn of the drain, inside `run`."""
    posts: list[tuple[str, str]] = []
    replies: list[steering.Reply] = []

    def bound(session: str) -> steering.Reply:
        reply = steering.current.get()
        assert reply is not None
        assert steering.bind("ann", session, profile="selfhosted.loop") is reply
        assert steering.bind("ann", session) is None, "one reply is bound once"

        async def steer(_text: str, key: str, _media: object) -> str:
            posts.append((session, key))
            return "processed"

        reply.open(session, steer, w._end, reports_inputs=True)
        replies.append(reply)
        return reply

    loading, loaded = asyncio.Event(), asyncio.Event()

    async def load() -> steering.Attached:
        loading.set()
        await loaded.wait()
        return steering.Attached("more")

    async def run(messages: list[Message], handed: Any) -> Any:
        first = bound("first")
        w.threads.set_responder(THREAD, "daimon")
        lost = await w.hand_over(messages, handed)
        assert await w.offer(b) == "taken"
        late = w.offer(c, load)
        await loading.wait()
        # The next turn, with no settling of the first: that one may have died.
        assert w.lease is not None
        w.lease.start_turn()
        second = bound("second")
        assert second is not first
        assert first.closed
        assert not second.closed
        assert (
            await w.queue.offer_for_answer(THREAD, "ann", "more", "d", answer=w.who_answers)
            == "queued"
        )
        loaded.set()
        assert await late == "queued"
        w.threads.set_responder(THREAD, "daimon")
        assert await w.offer(d) == "taken"
        await steering.settle(second)
        return lost

    await w.put(A, B, C, D)
    w.claim(a)
    assert w.lease is not None
    runs = iter([run])

    async def once(messages: list[Message], handed: Any) -> Any:
        return await next(runs, w.run)(messages, handed)

    await w.lease.drain(compose=w.compose, run=once)
    w.let_go()
    await w.finished()
    assert posts == [("first", "b"), ("second", "d")]
    # C was never posted, so a turn of its own answers it.
    assert w.composed == ["a", "c"]
    assert w.ended_as == {"b": ["taken"], "d": ["taken"]}
    await w.assert_rows({A: CARD, B: TAKEN, C: CARD, D: TAKEN})


async def test_a_post_already_on_its_way_when_the_thread_is_let_go_keeps_its_evidence(
    w: World,
) -> None:
    """This post cannot be called back, and the row is marked."""
    task = await w.busy()
    await w.put(B)
    w.slow["post b"] = "gate"
    offer = w.offer(b)
    await until(lambda: w.waiting_calls)
    assert w.lease is not None
    w.lease.abandon()
    w.gate.set()
    assert await offer == "offered"
    w.answers["b"] = "processed"
    await w.passes.run_once()
    w.paused["a"].set()
    await task
    # The pass asked as well; whoever heard it first writes the record.
    await until(lambda: not w.queue._shared.questions._tasks)
    await w.assert_rows({A: CARD, B: TAKEN})
    assert not any(line.startswith("pass tells") for line in w.order)


@pytest.mark.parametrize("fault", ["stubborn", "slow commit"])
@pytest.mark.parametrize("ends", ["abandoned", "cut off"])
async def test_a_mark_that_outlives_its_owner_sends_nothing(
    w: World, ends: str, fault: Fault
) -> None:
    """Not locked yet, it is never written; committing, it is found by the pass and cleared."""
    task = await w.busy()
    await w.put(B)
    w.faults["reserve_offer"] = [fault]
    offer = w.offer(b)
    await until(lambda: w.waiting_calls)
    assert w.lease is not None
    if ends == "abandoned":
        w.lease.abandon()
    else:
        w.let_go().finish()
    assert no_tokens(w)
    w.gate.set()
    assert await offer == "queued"
    await until(lambda: not w.open)
    assert "post b" not in w.order
    await w.assert_rows({B: MARKED if fault == "slow commit" else WAITING})
    w.paused["a"].set()
    await task
    await w.passes.run_once()
    await w.assert_rows({A: CARD, B: TOLD})
    assert [line for line in w.order if line.startswith("pass tells")] == ["pass tells b failed"]


@pytest.mark.parametrize("steps", range(8))
async def test_a_notice_that_was_sent_before_the_cut_off_is_recorded(w: World, steps: int) -> None:
    """The cut-off comes in the step in which the send returned, or a few steps later."""
    await w.put(A)
    w.claim(a)

    def finish_in(left: int) -> None:
        assert w.leaving is not None
        if left:
            asyncio.get_running_loop().call_soon(finish_in, left - 1)
        else:
            w.leaving.finish()

    async def say(message: Message) -> bool:
        said = await w.say(message)
        finish_in(steps)
        return said

    w.let_go(say=say)
    await w.finished()
    assert len(w.ended_as["a"]) == 1
    await until(lambda: no_tokens(w))
    await w.assert_rows({A: TOLD})
    await w.passes.run_once()
    assert _once(w, "a") == 1


async def test_a_notice_still_in_flight_at_the_cut_off_is_repeated(w: World) -> None:
    """Whether it arrived is not known, so the pass sends it: twice rather than never."""
    await w.put(A)
    w.claim(a)
    w.slow["say a"] = "hang"
    leaving = w.let_go()
    await until(lambda: w.waiting_calls)
    leaving.finish()
    await until(lambda: no_tokens(w))
    await w.assert_rows({A: UNTOLD})
    await w.passes.run_once()
    await w.assert_rows({A: TOLD})
    assert [line for line in w.order if "tells" in line] == ["pass tells a failed"]


async def test_two_claims_of_one_thread_have_one_winner(w: World) -> None:
    await w.put(A, B)
    won: list[str] = []

    async def arrive(message: Message) -> None:
        w.threads.add(THREAD)
        lease = w.queue.own(THREAD)
        assert w.add(message) == "added"
        if lease is None:
            return
        won.append(message.name)
        try:
            await lease.drain(compose=w.compose, run=w.run)
        finally:
            w.leaving = lease.release(say=w.say)

    await asyncio.gather(arrive(a), arrive(b))
    await w.finished()
    assert won == ["a"]
    assert w.order == ["run a", "run b", "release thread"]
    await w.assert_rows({A: CARD, B: CARD})


# Every await, one after the other.


def _once(w: World, name: str) -> int:
    """How often this message was answered or its sender told."""
    lines = (f"say {name}", f"pass tells {name} failed", f"pass tells {name} unknown")
    return sum(w.order.count(line) for line in lines)


async def _scene(
    w: World, wrap: Callable[[str, Any], Any], *, cut: bool, stopped: bool
) -> tuple[bool, bool]:
    """A turn with A; B is taken but its record fails, C is refused, D waits.

    `wrap(part, work)` is put around the drain, the hook that marks C, and the leaving.
    `cut` cancels the turn after its hand-over, which leaves all the others behind; `stopped`
    stops the queue right before that. Returned is whether A has its card, and whether the
    reply took B.
    """
    w.faults["record_taken"] = ["raise"]
    w.paused["a"] = asyncio.Event()
    w.up.clear()
    took = False

    async def handle() -> None:
        w.claim(a)
        assert w.lease is not None
        try:
            await wrap("drain", w.lease.drain(compose=w.compose, run=w.run))
        finally:
            w.let_go()

    task = asyncio.create_task(handle())
    await until(lambda: w.up or task.done())
    if not task.done():
        offers = [w.offer(b)]
        await asyncio.wait(offers)
        assert w.reply is not None
        reserve = w.reply.reserve
        if reserve is not None:
            w.reply.reserve = lambda key: _awaited(wrap("reserve", reserve(key)))
        if not task.done():
            await w.reply.confirm("b")
            took = w.reply.known("b") == "taken"
            w.answers["c"] = ENDED
            offers = [w.offer(c)]
            await asyncio.wait(offers)
            assert w.add(d) in ("added", "unowned", "stopping")
    if stopped:
        w.queue.stop()
    if cut:
        task.cancel()
    w.paused["a"].set()
    await asyncio.wait({task})
    await w.finished()
    return bool(w.up), took


async def _awaited[T](work: Any) -> T:
    return await work


@pytest.fixture
def wrapped_leaving(monkeypatch: pytest.MonkeyPatch) -> list[Callable[[str, Any], Any]]:
    """Puts the current scene's `wrap` around each leaving's worker, around what it does for
    each message, and around each telling, which has a task of its own."""
    wraps: list[Callable[[str, Any], Any]] = []
    work, settle, say = Leaving._work, Leaving._settle, Leaving._say

    async def wrapped(part: str, real: Any, *args: Any) -> Any:
        return await (wraps[-1](part, real(*args)) if wraps else real(*args))

    # patch-ok: these three pass the call through, and act between two of its steps.
    monkeypatch.setattr(Leaving, "_work", lambda *args: wrapped("leaving", work, *args))
    monkeypatch.setattr(
        Leaving,
        "_settle",
        lambda it, entry, *args: wrapped(
            f"settling {entry.message.name}", settle, it, entry, *args
        ),
    )
    monkeypatch.setattr(Leaving, "_say", lambda *args: wrapped("telling", say, *args))
    return wraps


_LEAVING = ("leaving", "settling b", "settling c", "settling d", "telling")
#: Where, what, and whether the queue was stopped before the thread was let go.
_BLOWS = [
    *((part, act, False) for part in ("drain", "reserve") for act in ("cancel", "abandon")),
    *((part, act, False) for part in ("drain", "reserve") for act in ("finish", "close")),
    *(("leaving", "close", stopped) for stopped in (False, True)),
    *(
        (part, act, stopped)
        for part in _LEAVING
        for act in ("cancel", "finish", "cut")
        for stopped in (False, True)
    ),
]


@pytest.mark.parametrize(
    ("on_stop", "part", "act", "stopped"),
    [
        (on_stop, *blow)
        for on_stop in ("fail", "leave")
        for blow in _BLOWS
        if (on_stop, blow[0], blow[2]) != ("leave", "telling", True)  # Nobody is told then.
    ],
)
async def test_a_blow_at_any_await_loses_no_token_and_no_message(
    w: World,
    wrapped_leaving: list[Callable[[str, Any], Any]],
    part: str,
    act: str,
    on_stop: Any,
    stopped: bool,
) -> None:
    """`act` lands at the first suspension of `part`, then the second, until none is left.

    After it some rounds of the pass finish what is left. Then every message was answered by
    a turn, taken by the reply, or told exactly once, and nobody holds anything.
    """
    w.on_stop = on_stop
    at = 1
    while await _blow_at(w, wrapped_leaving, part, act, at, stopped=stopped):
        at += 1
        assert at < 100, "the part never got through"
    assert at > 1, "the part was never suspended"


async def _blow_at(
    w: World,
    wraps: list[Callable[[str, Any], Any]],
    part: str,
    act: str,
    at: int,
    *,
    stopped: bool,
) -> bool:
    """One scene with one blow; False when `part` was over before it."""
    await w.clear()
    await w.put(A, B, C, D)
    w.order.clear()
    w.ended_as.clear()
    w.composed.clear()
    w.answers.clear()
    w.new_pass()
    queue = w.new_queue()
    closing: list[asyncio.Task[None]] = []
    parts: list[At[Any]] = []

    def blow() -> None:
        running = asyncio.current_task()
        assert running is not None
        if act == "cancel":
            running.cancel()
        elif act == "abandon" and w.lease is not None:
            w.lease.abandon()
        elif act == "finish":
            for leaving in list(queue._shared.leavings):
                leaving.finish()
        elif act in ("close", "cut"):
            closing.append(asyncio.create_task(queue.close(within_s=0 if act == "cut" else None)))

    def wrap(name: str, work: Any) -> Any:
        if name != part:
            return work
        parts.append(At(work, at - sum(each.suspended for each in parts), blow))
        return parts[-1]

    wraps.append(wrap)
    a_has_card, took_b = await _scene(
        w, wrap, cut=part not in ("drain", "reserve"), stopped=stopped
    )
    for task in closing:
        await task
    where = f"{act} at suspension {at} of the {part}: {w.order}"
    shared = queue._shared
    await until(lambda: not (w.open or w.passes._joined or shared.under_way))
    assert no_tokens(w), where
    assert not (shared.leavings or shared.leases), where
    for name, how in w.ended_as.items():
        assert len(how) == 1, f"{name} ended as {how}; {where}"
    for _ in range(3):
        await w.passes.run_once()
    # Only a queue that was cut off cannot learn what became of its offer any more.
    known = w.known(C)
    unknown = act == "cut" and known is not None and known[0] is None
    if unknown:
        await w.window_passes(C)
        await w.passes.run_once()
    assert no_tokens(w), where
    async with w.sessions() as session:
        found = await session.execute(text("SELECT id, ending FROM message_queue_shared"))
        endings = {name: ending for name, ending in found}
    assert set(endings) == set("abcd"), where
    assert not a_has_card or endings["a"] == "card", where
    assert not took_b or endings["b"] == "taken", where
    ran = [name for line in w.order if line.startswith("run") for name in line[4:].split()]
    rows: dict[Key, Any] = {}
    for name, ending in endings.items():
        if ending == "taken":
            assert name == "b" and "b" not in ran and _once(w, "b") == 0, where
        elif ending == "card":
            assert ran.count(name) == 1 and _once(w, name) == 0, where
        else:
            allowed = ("failed", "unknown") if unknown and name == "c" else ("failed",)
            assert ending in allowed and _once(w, name) == 1, (name, ending, where)
        rows["s", name] = {"taken": TAKEN, "card": CARD, "failed": TOLD, "unknown": UNKNOWN}[ending]
    await w.assert_rows(rows)  # Each as its last write left it: a telling is recorded, too.
    assert act in ("close", "cut") or not queue._shared.asks, where
    return sum(each.suspended for each in parts) >= at
