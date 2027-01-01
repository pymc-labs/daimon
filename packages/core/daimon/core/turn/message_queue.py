"""Follow-up messages of busy threads: who has each one, and when it runs.

A thread that is claimed has one `Lease`, bound to the task that claimed it. Its messages
wait there, run in turns (`Lease.drain`), or are offered to the reply that is running
(`MessageQueue.offer_for_answer`). `Lease.release` lets go of the thread at once and ends
what is left in the background (`Leaving`).

The queue schedules and never finishes a message by itself: every ending is a write on the
message's row (`daimon.core.turn.message_endings`). While the queue has a message it holds a
token for it, which keeps the periodic pass away. A token goes back when its message is
settled, or from a task's done-callback or a timer, so neither a cancel nor a call that hangs
can keep one. Giving a token back without deciding is always safe: the pass then finishes it.

An offer is marked on the row before it is sent. An `Ask` keeps what is known about it until
a write that uses it has committed; only a definite answer moves the message on.
"""

from __future__ import annotations

import asyncio
import weakref
from collections import deque
from collections.abc import (
    Awaitable,
    Callable,
    Collection,
    Generator,
    Hashable,
    Iterable,
    Mapping,
)
from contextlib import suppress
from dataclasses import dataclass
from functools import partial
from itertools import count
from typing import Any, Literal
from uuid import UUID

import structlog
from daimon.core.stores.message_endings import (
    Key,
    record_taken,
    release_offer,
    reserve_offer,
    still_offered,
)
from daimon.core.turn import steering
from daimon.core.turn.message_endings import Bag, MessagePass, Platform, end
from daimon.core.turn.thread_queue import HeldThreads
from sqlalchemy.ext.asyncio import AsyncSession

__all__ = ["Ask", "Entry", "Lease", "Leaving", "MessageQueue"]

log = structlog.get_logger(__name__)

type Permission = Literal["yes", "no", "unknown"]
#: How a message left the queue, other than into a turn: `lost` when its row was no longer
#: this process's to end, `left` when nothing was decided and the pass has it.
type Ended = Literal["taken", "dropped", "failed", "refused", "left", "lost"]
type Say[Message] = Callable[[Message], Awaitable[bool]]
type Hold[Message] = Callable[[Message], Awaitable[None]]
type Resume[Message] = Callable[[Message], asyncio.Task[Any]]
type Compose[Message] = Callable[[list[Message]], list[list[Message]]]
type Handed = Callable[[Collection[Key]], None]
#: Runs one turn to its end and returns the messages it lost before it started.
type Run[Message] = Callable[[list[Message], Handed], Awaitable[Collection[Key]]]


@dataclass(eq=False)
class Entry[Message]:
    """A message the queue has."""

    #: Arrival number in this process; every order here is by it.
    seq: int
    key: Key
    message: Message
    offer_key: str
    #: Left out of every turn: it ends refused and silent, whoever ends it.
    dropped: bool = False


@dataclass(eq=False)
class Ask[Thread]:
    """What is known about one offer. It may outlive its entry, so it does not name it."""

    thread: Thread
    #: Let go once `result` is known.
    reply: steering.Reply | None
    #: The card intent of the reply's turn when the offer was made.
    intent_id: UUID
    key: Key
    offer_key: str
    #: The write that marks the row, so that it can be cancelled.
    reserve: asyncio.Future[bool] | None = None
    #: The pass's question to the reply's backend, while it runs.
    question: asyncio.Future[None] | None = None
    #: The mark may no longer be written.
    revoked: bool = False
    #: The row was told that the reply took the message.
    recorded: bool = False
    result: Literal["taken", "not_taken"] | None = None

    def revoke(self) -> None:
        self.revoked = True
        if self.reserve is not None:
            _cancel(self.reserve)

    def learn(self, status: Literal["taken", "not_taken"]) -> None:
        if self.result == "taken":  # A delivery outranks a refusal.
            return
        if status == "not_taken":
            self.revoke()
        self.result, self.reply = status, None

    def learn_known(self) -> None:
        """Learn what the reply is certain of already."""
        if self.reply is not None:
            status = self.reply.known(self.offer_key)
            if status is not None and status != "undecided":
                self.learn(status)


#: What a forced close gives the calls it cancelled to roll back and end.
_ROLLBACK_S = 1.0

#: How many database calls all leavings of a queue wait for at once: a stop can leave hundreds
#: of messages, and the rest of the process needs connections of the same pool. A call that is
#: given up gives its slot back although its transaction may still be on its way out, so for
#: that moment more connections can be in use.
_CALLS_AT_ONCE = 4

#: The loop keeps only weak references to tasks, and an abandoned call has no other owner.
_running: set[asyncio.Future[Any]] = set()

#: The calls `_cancel` cancelled.
_cancelled: weakref.WeakSet[asyncio.Future[Any]] = weakref.WeakSet()

#: The transactions whose work is over, and which now commit or roll back and let go.
_letting_go: set[asyncio.Future[Any]] = set()


def _cancel(task: asyncio.Future[Any]) -> None:
    """Cancel a call, unless that would only break off its clean-up, as the pass's module does:
    once it was cancelled here, and once its transaction is on its way out. Its connection
    would be missing from the pool until the garbage collector found it.

    `task.cancelling()` cannot tell: a time-out inside the call that is due in this same step
    has counted there too, and it would swallow a cancel that was left out."""
    if task not in _cancelled and task not in _letting_go:
        _cancelled.add(task)
        task.cancel()


class _Calls:
    """One owner's outside calls, each in a task of its own. Each is also in the queue's
    `under_way` until it is done, which can be long after its owner was."""

    def __init__(self, under_way: set[asyncio.Future[Any]]) -> None:
        self._tasks: set[asyncio.Future[Any]] = set()
        self._under_way = under_way
        self.closed = False

    def start[T](self, work: Awaitable[T]) -> asyncio.Future[T]:
        if self.closed:
            if asyncio.iscoroutine(work):
                work.close()
            raise RuntimeError("its owner was cut off")
        task = asyncio.ensure_future(work)
        self._tasks.add(task)
        self._under_way.add(task)
        _running.add(task)
        task.add_done_callback(self._ended)
        return task

    def _ended(self, task: asyncio.Future[Any]) -> None:
        self._tasks.discard(task)
        self._under_way.discard(task)
        _running.discard(task)
        if not task.cancelled():
            task.exception()  # Read, so that an abandoned call's error is not reported as lost.

    async def within[T](self, seconds: float | None, work: Awaitable[T]) -> T:
        """The call's result. One that takes longer, or whose waiter is cancelled, is
        cancelled and not awaited: it can hang while it closes. Only the former raises
        `TimeoutError` here. A call cancelled by anyone else raises `ConnectionAbortedError`:
        it failed, which is not a cancel of its waiter and says nothing of the time."""
        task = self.start(work)
        try:
            await asyncio.wait({task}, timeout=seconds)
        finally:
            ended = task.done()
            _cancel(task)
        if not ended:
            raise TimeoutError("no answer in time")
        if task.cancelled():
            raise ConnectionAbortedError("the call was cancelled by somebody else")
        return task.result()

    def close(self) -> None:
        """Start no call from now on, and cancel those under way."""
        self.closed = True
        for task in list(self._tasks):
            _cancel(task)


class _Shared[Thread: Hashable, Message]:
    """What a queue, its leases and its leavings all use."""

    def __init__(
        self,
        platform: Platform,
        threads: HeldThreads[Thread],
        joined_by: MessagePass,
        *,
        accepts: Callable[[Thread, steering.Reply], UUID | None],
        may_act: Callable[[], bool],
        may_post: Callable[[Message], Awaitable[Permission]],
        ended: Callable[[Message, Ended], None],
        release: Callable[[Thread], None],
        on_stop: Literal["leave", "fail"],
        deadline_s: float,
        say_s: float,
        settle_s: float,
    ) -> None:
        self.platform = platform
        self.threads = threads
        self.joined_by = joined_by
        self.accepts = accepts
        self.may_act = may_act
        self.may_post = may_post
        self.ended = ended
        self.release = release
        self.on_stop = on_stop
        self.deadline_s = deadline_s
        self.say_s = say_s
        self.settle_s = settle_s
        self.stopping = False
        self.leases: dict[Thread, Lease[Thread, Message]] = {}
        self.leavings: set[Leaving[Thread, Message]] = set()
        self.asks: dict[Key, Ask[Thread]] = {}
        #: Taken before a call's time starts to run, and never held while a notice is sent.
        self.slots = asyncio.Semaphore(_CALLS_AT_ONCE)
        #: Every task this queue started and that is not done, whoever's it was.
        self.under_way: set[asyncio.Future[Any]] = set()
        #: Calls that belong to no leaving.
        self.calls = _Calls(self.under_way)
        #: What the pass wants to know of replies, and the end of a reply that a cancel cut
        #: short; each has the reply's own bounds.
        self.questions = _Calls(self.under_way)
        self._settling: dict[steering.Reply, asyncio.Future[None]] = {}
        #: Every reply whose offers this queue records.
        self.replies: weakref.WeakSet[steering.Reply] = weakref.WeakSet()
        self._carried: set[asyncio.Task[Any]] = set()

    def acts(self) -> bool:
        """Whether new work may start in this very step. Asked again after every wait."""
        return not self.stopping and self.may_act()

    def bag(self) -> Bag[Entry[Message]]:
        return self.platform.held.bag()

    def tell(self, entry: Entry[Message], how: Ended) -> None:
        try:
            self.ended(entry.message, how)
        except Exception as error:
            _failed("ended", error, entry.key)

    def carry(self, keys: Collection[Key], task: asyncio.Task[Any]) -> None:
        held: Bag[None] = self.platform.held.bag()
        for key in keys:
            held.put(key, None)

        def let_go(_: object) -> None:
            held.clear()
            self._carried.discard(task)

        self._carried.add(task)  # The loop alone would not keep it, nor then call back.
        task.add_done_callback(let_go)

    def is_offered(self, key: Key) -> bool:
        holders = (*self.leases.values(), *self.leavings)
        return any(key in holder.offered for holder in holders)

    def drop(self, ask: Ask[Thread]) -> None:
        if self.asks.get(ask.key) is ask:
            del self.asks[ask.key]

    async def end(
        self,
        calls: _Calls,
        entries: Iterable[Entry[Message]],
        ending: Literal["failed", "refused"],
        *,
        say: Callable[[], Awaitable[bool]] | None,
        live: Callable[[], bool],
    ) -> list[Key]:
        work = end(
            self.platform,
            [entry.key for entry in entries],
            ending,
            say=say,
            joined_by=self.joined_by,
            deadline_s=self.deadline_s,
            live=live,
        )
        return await calls.within(None, work)

    async def transact[T](self, work: Callable[[AsyncSession], Awaitable[T]]) -> T:
        """One transaction, which has the task it runs in to itself."""
        task = asyncio.current_task()
        assert task is not None  # A coroutine always runs in a task.
        try:
            async with self.platform.transaction() as session:
                try:
                    return await work(session)
                finally:
                    _letting_go.add(task)
        finally:
            _letting_go.discard(task)

    async def mark(self, ask: Ask[Thread]) -> bool:
        platform = self.platform
        return await self.transact(
            lambda session: reserve_offer(
                session,
                platform.rows,
                ask.key,
                me=platform.me,
                intent_id=ask.intent_id,
                proceed=lambda: not ask.revoked and self.acts(),
            )
        )

    async def record(self, calls: _Calls, ask: Ask[Thread]) -> None:
        """Write that the reply took the message. Any answer will do: a row that did not
        match was settled before."""
        rows = self.platform.rows
        write = self.transact(
            lambda session: record_taken(session, rows, ask.key, intent_id=ask.intent_id)
        )
        await calls.within(self.deadline_s, write)
        ask.recorded = True

    async def taken(self, offers: dict[str, Ask[Thread]], offer_key: str) -> None:
        """The reply's backend took an offer (`steering.Reply.on_taken`)."""
        if (ask := offers.get(offer_key)) is not None:
            ask.learn("taken")
            await self.record(self.calls, ask)

    async def withdraw(
        self, calls: _Calls, ask: Ask[Thread]
    ) -> Literal["cleared", "unmarked", "gone"]:
        rows, me = self.platform.rows, self.platform.me
        write = self.transact(
            lambda session: release_offer(session, rows, ask.key, me=me, intent_id=ask.intent_id)
        )
        return await calls.within(self.deadline_s, write)

    async def look(self, ask: Ask[Thread]) -> bool:
        """Whether the message's row still waits for this offer's answer."""
        rows = self.platform.rows
        return await self.transact(
            lambda session: still_offered(session, rows, ask.key, intent_id=ask.intent_id)
        )

    async def look_up(self, reply: steering.Reply, ask: Ask[Thread]) -> None:
        """Ask a reply whose turn is over about an offer, ending it first if a cancel cut
        that short."""
        if not reply.settled:
            await asyncio.wait({self._settle(reply)})
        await self.read(reply, ask)

    def _settle(self, reply: steering.Reply) -> asyncio.Future[None]:
        """End a reply once for all who ask about its offers, however many do. That is over
        when its calls are: one that hears its cancel can need a moment more to end, and only
        the bound of whoever asks can tell it from one that does not."""
        if (settling := self._settling.get(reply)) is None:
            settling = self._settling[reply] = self.questions.start(self._end(reply))
            settling.add_done_callback(lambda _: self._settling.pop(reply, None))
        return settling

    async def _end(self, reply: steering.Reply) -> None:
        await steering.settle(reply)
        await reply.settling_ended()

    async def read(self, reply: steering.Reply, ask: Ask[Thread]) -> None:
        try:
            status = await reply.resolve(ask.offer_key)
        except Exception as error:
            _failed("resolve", error, ask.key)
            return
        if status != "undecided":
            ask.learn(status)

    async def resolve(
        self,
        calls: _Calls,
        entries: Iterable[Entry[Message]],
        offered: Bag[Entry[Message]],
        into: Bag[Entry[Message]],
        *,
        live: Callable[[], bool],
    ) -> None:
        """Move each offer whose answer is certain out of `offered`: a free one `into` the
        messages that may run. An undecided one, or one whose write failed, stays.

        A question can ignore its cancel. So the wait for it has a bound of its own, and its
        reply is asked nothing more until it ends: whoever waits behind it waits for it once."""
        for entry in entries:
            if not live():
                return
            if not _has(offered, entry):
                continue
            ask = self.asks[entry.key]
            try:
                ask.learn_known()
                if (reply := ask.reply) is not None and not reply.stuck:
                    try:
                        await calls.within(self.settle_s, self.look_up(reply, ask))
                    except (TimeoutError, ConnectionAbortedError) as error:
                        if isinstance(error, TimeoutError):  # Only time says that it is stuck.
                            reply.give_up()
                        _failed("resolve", error, entry.key)
                        ask.learn_known()  # Settling may have learned it before another offer hung.
                    if not live():
                        return
                    if not _has(offered, entry):  # Let go of meanwhile: the pass has the row.
                        continue
                if ask.result == "taken":
                    if not ask.recorded:
                        await self.record(calls, ask)
                    row = "taken"
                elif ask.result == "not_taken":
                    row = await self.withdraw(calls, ask)
                else:
                    continue
            except Exception as error:
                _failed("offer", error, entry.key)
                continue
            if not _has(offered, entry):  # Let go of meanwhile; the pass still needs the ask.
                continue
            self.drop(ask)
            if row in ("cleared", "unmarked"):
                into.put(entry.key, entry)
                offered.pop(entry.key)
            else:
                offered.pop(entry.key)
                self.tell(entry, "taken" if row == "taken" else "lost")


class Lease[Thread: Hashable, Message]:
    """One claimed thread and its messages, for as long as its task has the claim."""

    def __init__(
        self, shared: _Shared[Thread, Message], thread: Thread, task: asyncio.Task[Any]
    ) -> None:
        self._shared = shared
        self._thread = thread
        self._task = task
        self._draining = False
        self._leaving: Leaving[Thread, Message] | None = None
        self._reply: steering.Reply | None = None
        #: For offers to a turn that is over: when the pass gets them.
        self._timers: dict[Entry[Message], asyncio.TimerHandle] = {}
        #: Not picked for a turn yet.
        self.waiting = shared.bag()
        #: Picked, in turns that have not started.
        self.flying = shared.bag()
        #: In the turn that runs, until that turn hands them to its card.
        self.running = shared.bag()
        #: Offered to a reply, with or without a mark on the row, and not resolved.
        self.offered = shared.bag()
        #: Left out of every turn, and the write that ends them failed: `release` tries again.
        self.dropped = shared.bag()
        task.add_done_callback(self._task_ended)
        if (reply := shared.threads.reply(thread)) is not None:
            self._arm(reply)

    @property
    def live(self) -> bool:
        return self._leaving is None

    def has(self, key: Key) -> bool:
        bags = (self.waiting, self.flying, self.running, self.offered, self.dropped)
        return any(key in bag for bag in bags)

    def waiting_for(self, offer_key: str) -> Entry[Message] | None:
        """The message, if no turn has picked it and no reply was offered it."""
        found = (entry for _, entry in self.waiting.items() if entry.offer_key == offer_key)
        return next(found, None)

    def start_turn(self) -> bool:
        """Start a turn of the thread in this context; messages are offered to its reply.

        False, with nothing started, when this process may start no more work: the caller
        must not run the turn. `drain` calls it for its own turns. A caller that runs another
        turn under the same claim calls it too: a reply is bound to one turn, so the next
        needs its own.
        """
        if not self.live:
            raise RuntimeError("the thread was let go")
        if not self._shared.acts():
            return False
        self.shut_reply()
        self._shared.threads.start_turn(self._thread)
        if (reply := self._shared.threads.reply(self._thread)) is not None:
            self._arm(reply)
        # What is still offered was offered to a turn that is over. An answer that never comes
        # must not keep it from the pass for as long as further turns run.
        loop = asyncio.get_running_loop()
        for _, entry in self.offered.items():
            if entry not in self._timers:
                self._timers[entry] = loop.call_later(self._shared.settle_s, self._let_go, entry)
        return True

    def _let_go(self, entry: Entry[Message]) -> None:
        """Leave an offer nobody could account for to the pass, which still asks, and tells
        the sender once its window is over."""
        del self._timers[entry]
        if _has(self.offered, entry):
            self._shared.asks[entry.key].revoke()  # Before the token goes, as in `finish`.
            self.offered.pop(entry.key)
            self._shared.tell(entry, "left")

    def shut_reply(self) -> None:
        """Nothing more is offered to the current reply: its turn or the lease is over. An
        offer that still marks its row or reads its files is not posted; one that was posted
        keeps its mark."""
        if self._reply is not None:
            self._reply.shut()

    async def drain(self, *, compose: Compose[Message], run: Run[Message]) -> None:
        """Run what waits, turn by turn, until nothing does or the queue stops.

        `compose` groups messages into turns; one it leaves out ends silently. `run` calls
        `handed` in the step in which another owner took the messages, and returns those
        that turned out to be someone else's: then nothing ran, and the rest is grouped
        again. Call `release` next, with no await between.
        """
        if not self.live:
            raise RuntimeError("the thread was let go")
        if self._draining:
            raise RuntimeError("the thread is being drained")
        self._draining = True
        try:
            while not self._over():
                if not await self._round(compose, run):
                    return
        finally:
            self._draining = False

    def release(
        self,
        *,
        say: Say[Message] | None = None,
        hold: Hold[Message] | None = None,
        resume: Resume[Message] | None = None,
    ) -> Leaving[Thread, Message]:
        """Let go of the thread now; what is left is ended in the background.

        `say` tells one sender that the message failed; without it they end silently.
        `hold` tells one sender at a stop that the message runs later. `resume` starts a
        task that admits a message again, for a caller that did not drain.
        """
        if self._leaving is not None:
            return self._leaving
        leaving = self._detach()
        leaving.begin(say, hold)
        if resume is not None:
            leaving.hand_over(resume)
        return leaving

    def abandon(self) -> None:
        """Let go with nothing ended: for a lease whose task never got to `release`."""
        if self.live:
            self._detach().finish()
            _report("message_queue.lease_abandoned", {"thread": str(self._thread)}, error=True)

    def _task_ended(self, _: object) -> None:
        self.abandon()

    def _detach(self) -> Leaving[Thread, Message]:
        shared = self._shared
        leaving = self._leaving = Leaving(shared)
        shared.leavings.add(leaving)
        for timer in self._timers.values():
            timer.cancel()
        self._timers.clear()
        for bag in (self.waiting, self.flying, self.running, self.dropped):
            bag.move_to(leaving.owed)
        self.offered.move_to(leaving.offered)
        self._task.remove_done_callback(self._task_ended)
        del shared.leases[self._thread]
        self.shut_reply()
        try:
            shared.release(self._thread)
        except Exception as error:
            _failed("release", error)
        return leaving

    def _over(self) -> bool:
        return not self._shared.acts() or not self.live

    async def _round(self, compose: Compose[Message], run: Run[Message]) -> bool:
        """Pick one batch and run it; False when there is nothing left to pick."""
        shared = self._shared
        # The batch is what waits now: picked before the first await, as offers that turn out
        # free may join it and messages that arrive meanwhile may not.
        self.waiting.move_to(self.flying)
        asked = _in_order(self.offered)
        await shared.resolve(shared.calls, asked, self.offered, self.flying, live=lambda: self.live)
        if self._over():
            return False
        if not self.flying:
            arrived = (entry for _, entry in self.offered.items() if entry not in asked)
            return bool(self.waiting) or any(arrived)
        turns = deque(await self._group(compose, _in_order(self.flying)))
        while turns:
            if self._over():
                return False
            turn = [entry for entry in turns.popleft() if _has(self.flying, entry)]
            if not turn:
                continue
            for entry in turn:
                self.running.put(entry.key, entry)
                self.flying.pop(entry.key)
            rest = await self._run(run, turn)
            if self._over():
                return False
            if rest:
                for entry in rest:
                    self.flying.put(entry.key, entry)
                    self.running.pop(entry.key)
                turns.extendleft(reversed(await self._group(compose, rest)))
        return True

    async def _run(self, run: Run[Message], turn: list[Entry[Message]]) -> list[Entry[Message]]:
        """Run one turn. Returned are the messages of a turn that did not start, without those
        it lost."""

        def handed(keys: Collection[Key]) -> None:
            for key in keys:
                if key in self.running:
                    self.running.pop(key)

        if not self.start_turn():
            return turn
        lost = set(await run([entry.message for entry in turn], handed))
        gone = [entry for entry in turn if entry.key in lost and _has(self.running, entry)]
        for entry in gone:
            self.running.pop(entry.key)
            self._shared.tell(entry, "lost")
        rest = [entry for entry in turn if _has(self.running, entry)]
        if rest and not gone:
            raise RuntimeError("a turn returned without handing over its messages")
        return rest

    async def _group(
        self, compose: Compose[Message], entries: list[Entry[Message]]
    ) -> list[list[Entry[Message]]]:
        """The turns of `entries`, once those that are in none of them are ended."""
        by_message = {id(entry.message): entry for entry in entries}
        composed = compose([entry.message for entry in entries])
        turns = [[by_message[id(message)] for message in turn] for turn in composed]
        used = {entry.key for turn in turns for entry in turn}
        dropped = [entry for entry in entries if entry.key not in used]
        if dropped:
            for entry in dropped:
                entry.dropped = True
            ended: list[Key] = []
            try:
                ended = await self._shared.end(
                    self._shared.calls, dropped, "refused", say=None, live=lambda: self.live
                )
            except Exception as error:
                _failed("drop", error)
                for entry in dropped:
                    if _has(self.flying, entry):
                        self.dropped.put(entry.key, entry)
                        self.flying.pop(entry.key)
            for entry in dropped:
                if _has(self.flying, entry):
                    self.flying.pop(entry.key)
                    self._shared.tell(entry, "dropped" if entry.key in ended else "lost")
        return turns

    def _arm(self, reply: steering.Reply) -> None:
        offers: dict[str, Ask[Thread]] = {}
        self._reply = reply
        self._shared.replies.add(reply)
        reply.keeps_record = True
        reply.reserve = partial(self._reserve, reply, offers)
        reply.on_taken = partial(self._shared.taken, offers)

    async def _reserve(
        self, reply: steering.Reply, offers: dict[str, Ask[Thread]], offer_key: str
    ) -> bool:
        """Mark the message's row before the offer is sent (`steering.Reply.reserve`).

        On any other exit than True nothing was sent, and whether the row is marked is not
        known: the message stays in `offered`, and `resolve` finds out.
        """
        shared = self._shared
        entry = self.waiting_for(offer_key)
        if entry is None or reply.closed or not reply.reports_inputs:
            return False
        if entry.key in shared.asks:  # An earlier offer of this message is not over yet.
            return False
        if (intent_id := shared.accepts(self._thread, reply)) is None:
            return False
        if not shared.acts():
            return False
        ask = Ask(self._thread, reply, intent_id, entry.key, offer_key)
        self.offered.put(entry.key, entry)
        self.waiting.pop(entry.key)
        shared.asks[entry.key] = offers[offer_key] = ask
        ask.reserve = marking = shared.calls.start(shared.mark(ask))
        may_send = False
        try:
            await asyncio.wait({marking}, timeout=shared.deadline_s)
            if marking.done() and not marking.cancelled():
                ask.reserve = None
                if (error := marking.exception()) is not None:
                    _failed("reserve", error, entry.key)
                else:
                    may_send = marking.result() and shared.acts()
            return may_send
        finally:
            if not may_send:
                ask.revoke()


class Leaving[Thread: Hashable, Message]:
    """What a thread's lease left behind, while it is being ended. Awaiting it is optional
    and waits until it is finished; a cancel of the waiter does not touch the work."""

    def __init__(self, shared: _Shared[Thread, Message]) -> None:
        self._shared = shared
        self._calls = _Calls(shared.under_way)
        self._timer: asyncio.TimerHandle | None = None
        self._told: set[Key] = set()
        #: Messages that may be ended.
        self.owed = shared.bag()
        self.offered = shared.bag()
        self.finished: asyncio.Future[None] = asyncio.get_running_loop().create_future()

    def __await__(self) -> Generator[Any, None, None]:
        return asyncio.shield(self.finished).__await__()

    @property
    def live(self) -> bool:
        """Whether it may still act. A caller's `hold` and `say` check it after each wait of
        their own and right before they send."""
        return not self.finished.done()

    def begin(self, say: Say[Message] | None, hold: Hold[Message] | None) -> None:
        loop = asyncio.get_running_loop()
        self._timer = loop.call_later(self._shared.settle_s, self.finish)
        self._calls.start(self._work(say, hold)).add_done_callback(self._work_ended)

    def hand_over(self, resume: Resume[Message]) -> None:
        for entry in _in_order(self.owed):
            if entry.dropped:
                continue
            if not self._shared.acts():
                return
            try:
                task = resume(entry.message)
            except Exception as error:
                _failed("resume", error, entry.key)
                continue
            self._shared.carry([entry.key], task)
            self.owed.pop(entry.key)

    def finish(self) -> None:
        """Give every token back, whatever the worker is doing. Runs once."""
        if not self.live:
            return
        self.finished.set_result(None)
        # Before the tokens go: a mark written after the pass read the row would be lost.
        for key, _ in self.offered.items():
            self._shared.asks[key].revoke()
        if self._timer is not None:
            self._timer.cancel()
        self._calls.close()
        left = sorted([*_in_order(self.owed), *_in_order(self.offered)], key=_seq)
        self.owed.clear()
        self.offered.clear()
        self._shared.leavings.discard(self)
        for entry in left:
            self._tell(entry, "left")

    def _work_ended(self, worker: asyncio.Future[None]) -> None:
        if not worker.cancelled() and (error := worker.exception()) is not None:
            _failed("leaving", error)
        self.finish()

    def _tell(self, entry: Entry[Message], how: Ended) -> None:
        if entry.key not in self._told:
            self._told.add(entry.key)
            self._shared.tell(entry, how)

    async def _work(self, say: Say[Message] | None, hold: Hold[Message] | None) -> None:
        """Each message on its own and all at once: a call that hangs costs its own message
        its time, and no other."""
        entries = [*_in_order(self.owed), *_in_order(self.offered)]
        if entries:
            await asyncio.wait(
                [self._calls.start(self._settle(entry, say, hold)) for entry in entries]
            )

    async def _settle(
        self, entry: Entry[Message], say: Say[Message] | None, hold: Hold[Message] | None
    ) -> None:
        try:
            if _has(self.offered, entry):
                await self._resolve(entry)
            if _has(self.owed, entry):
                await self._end(entry, say, hold)
        except Exception as error:
            _failed("end", error, entry.key)
        self._let_go(entry)

    def _let_go(self, entry: Entry[Message]) -> None:
        """Give one message's token back: nothing more is done for it here."""
        if _has(self.offered, entry):
            self._shared.asks[entry.key].revoke()
            self.offered.pop(entry.key)
        elif _has(self.owed, entry):
            self.owed.pop(entry.key)
        else:
            return
        self._tell(entry, "left")

    async def _resolve(self, entry: Entry[Message]) -> None:
        """Make an offered message one that may be ended, if its reply did not take it."""
        shared = self._shared
        ask = shared.asks[entry.key]
        ask.learn_known()
        if ask.reply is not None and not ask.reply.stuck:
            try:
                await self._calls.within(shared.say_s, shared.look_up(ask.reply, ask))
            except (TimeoutError, ConnectionAbortedError) as error:
                _failed("resolve", error, entry.key)
                ask.learn_known()  # Settling may have learned it before another offer hung.
        if ask.result is not None:
            async with shared.slots:
                await shared.resolve(
                    self._calls, [entry], self.offered, self.owed, live=lambda: self.live
                )

    async def _end(
        self, entry: Entry[Message], say: Say[Message] | None, hold: Hold[Message] | None
    ) -> None:
        """End one message, or leave it to the next process and tell its sender so."""
        if entry.dropped:
            decided = await self._decide(entry, "refused", None)
            self._tell(entry, "dropped" if decided else "lost")
            return
        if self._leaves_to_next() and not self._shared.stopping:
            return  # This process lost its messages: it tells nobody anything.
        notice = hold if self._leaves_to_next() else say
        permission = "no" if notice is None else await self._may_post(entry)
        if not self._leaves_to_next():
            if permission == "unknown":
                return
            how = "failed" if permission == "yes" and say is not None else "refused"
            decided = await self._decide(entry, how, say if how == "failed" else None)
            if decided is not None:
                self._tell(entry, how if decided else "lost")
                return
        # The queue stopped, perhaps while this message waited for its answer or its decision.
        if self._shared.stopping and hold is not None and permission == "yes" and self.live:
            await self._hold(entry, hold)

    async def _decide(
        self,
        entry: Entry[Message],
        ending: Literal["failed", "refused"],
        say: Say[Message] | None,
    ) -> list[Key] | None:
        """What was decided; None when a stop came first and leaves it to the next process."""
        slots, has_slot = self._shared.slots, True
        decides = left = False

        def give_back() -> None:
            nonlocal has_slot
            if has_slot:
                has_slot = False
                slots.release()

        async def tell() -> bool:
            give_back()  # The decision is written.
            return say is not None and await self._say(say, entry)

        def live() -> bool:
            """Asked under the row's lock; and again before the telling, which a stop that
            came after the decision does not call off."""
            nonlocal decides, left
            if not decides and self._leaves_to_next() and not entry.dropped:
                left = True
                return False
            decides = self.live
            return decides

        await slots.acquire()
        try:
            if not entry.dropped and self._leaves_to_next():
                return None
            decided = await self._shared.end(
                self._calls, [entry], ending, say=None if say is None else tell, live=live
            )
        finally:
            give_back()
        return None if left else decided

    def _leaves_to_next(self) -> bool:
        return self._shared.on_stop == "leave" and not self._shared.acts()

    async def _may_post(self, entry: Entry[Message]) -> Permission:
        try:
            return await self._calls.within(
                self._shared.say_s, self._shared.may_post(entry.message)
            )
        except Exception as error:
            _failed("may_post", error, entry.key)
            return "unknown"

    async def _say(self, say: Say[Message], entry: Entry[Message]) -> bool:
        """Whether the sender was told. A send that ended counts, also when the cut-off comes
        before `end` has heard of it: it is recorded, and the pass does not repeat it."""
        told = False

        async def tell() -> None:
            nonlocal told
            told = await say(entry.message)

        try:
            await self._calls.within(self._shared.say_s, tell())
        except asyncio.CancelledError:
            if not told:
                raise
        except Exception as error:
            _failed("say", error, entry.key)
        return told

    async def _hold(self, entry: Entry[Message], hold: Hold[Message]) -> None:
        try:
            await self._calls.within(self._shared.say_s, hold(entry.message))
        except Exception as error:
            _failed("hold", error, entry.key)


class MessageQueue[Thread: Hashable, Message]:
    """The follow-up queue of one adapter process."""

    def __init__(
        self,
        platform: Platform,
        threads: HeldThreads[Thread],
        *,
        joined_by: MessagePass,
        key_of: Callable[[Message], Key],
        offer_key: Callable[[Message], str],
        accepts: Callable[[Thread, steering.Reply], UUID | None],
        may_act: Callable[[], bool],
        may_post: Callable[[Message], Awaitable[Permission]],
        ended: Callable[[Message, Ended], None],
        release: Callable[[Thread], None],
        on_stop: Literal["leave", "fail"],
        deadline_s: float = 5.0,
        say_s: float = 10.0,
        settle_s: float = 30.0,
    ) -> None:
        """`may_act` is the platform's one check that this process may still start work: it is
        not stopping, did not lose its messages to another process, and its last confirmed
        heartbeat is fresh. It is asked, without I/O, in the step that acts, after every wait.
        `accepts` gives the card intent recorded for that very reply's turn, None when it
        has none. `ended` is called once for each message that leaves the queue other than
        into a turn or a `resume`; `release` lets go of the thread in the adapter. Neither
        may wait. `joined_by` is the pass that waits for this queue's confirmations when it
        closes. Bounds: `deadline_s` each store call, `say_s` each call to the platform,
        `settle_s` everything a released lease still does.
        """
        self._shared = _Shared[Thread, Message](
            platform,
            threads,
            joined_by,
            accepts=accepts,
            may_act=may_act,
            may_post=may_post,
            ended=ended,
            release=release,
            on_stop=on_stop,
            deadline_s=deadline_s,
            say_s=say_s,
            settle_s=settle_s,
        )
        self._key_of = key_of
        self._offer_key = offer_key
        self._arrivals = count()
        self._closing = False

    @property
    def stopping(self) -> bool:
        return self._shared.stopping

    def own(
        self, thread: Thread, *, task: asyncio.Task[Any] | None = None
    ) -> Lease[Thread, Message] | None:
        """Take a thread claimed in this same step, until `Lease.release`.

        None when it has a lease already, or when this process may start no more work. Then
        the caller runs nothing, and takes back a claim of its own. The lease ends with
        `task`, the running one by default: name the parent when a child claims for it.
        """
        shared = self._shared
        if thread not in shared.threads:
            raise RuntimeError("the thread is not claimed")
        if thread in shared.leases or not shared.acts():
            return None
        owner = task or asyncio.current_task()
        if owner is None:
            raise RuntimeError("a lease needs a task")
        lease = shared.leases[thread] = Lease(shared, thread, owner)
        return lease

    def add(
        self, thread: Thread, message: Message
    ) -> Literal["added", "stopping", "duplicate", "unowned"]:
        """Queue a message whose token the caller holds from before its claim until now.

        Only `added` holds it from here on. `stopping`: this process starts no more work, and
        the message stays stored for the next one.
        """
        if not self._shared.acts():
            return "stopping"
        if (lease := self._shared.leases.get(thread)) is None:
            return "unowned"
        key = self._key_of(message)
        if lease.has(key):
            return "duplicate"
        entry = Entry(next(self._arrivals), key, message, self._offer_key(message))
        lease.waiting.put(key, entry)
        return "added"

    def carry(self, keys: Collection[Key], task: asyncio.Task[Any]) -> None:
        """Hold messages for as long as `task`, which will admit them again, runs."""
        self._shared.carry(keys, task)

    async def offer_for_answer(
        self,
        thread: Thread,
        person: str,
        text: str,
        message_key: str,
        *,
        answer: Callable[[], Awaitable[str | None]],
        load: steering.Load | None = None,
    ) -> Literal["taken", "offered", "queued", "stopping"]:
        """Offer a message to the thread's running reply, right after `add` with no await
        between. `message_key` is its `offer_key`.

        The result only says which receipt the sender gets; it proves nothing about the row,
        and whatever it is, the queue has the message and the caller does nothing else with
        it. A refused offer changes nothing about the message: it waits here as before, and
        ends like everything that waits when its turn does not come. With `on_stop` "fail"
        it is then decided and told like any failure, by a write that needs this process to
        be alive and a `say` the adapter may refuse; with "leave" the next process has it.
        `stopping`: this process may start no more work. `queued` can also follow a refusal,
        and after `stopping` the message can have run already, during the lookup.

        `answer` looks up the agent that would answer it now; only a reply of that same
        agent (`HeldThreads.set_responder`) gets it. The message may start a turn of its own
        during the lookup, so it is offered only if it still waits for the turn that ran
        when this was called. The lookup has the time of one call to the platform.
        """
        shared = self._shared

        def not_sent() -> Literal["queued", "stopping"]:
            return "queued" if shared.acts() else "stopping"

        threads, lease, reply = shared.threads, shared.leases.get(thread), None
        if lease is not None and shared.acts() and threads.has_responder(thread):
            reply = threads.reply(thread)
        entry = None if lease is None else lease.waiting_for(message_key)
        if lease is None or reply is None or entry is None:
            return not_sent()
        turn = threads.generation(thread)
        try:
            name = await shared.calls.within(shared.say_s, answer())
        except Exception as error:
            _failed("answer", error, entry.key)
            return not_sent()
        # From here to the task that marks the row there is no await.
        if not (
            shared.acts()
            and shared.leases.get(thread) is lease
            and threads.is_current(thread, turn)
            and threads.reply(thread) is reply
            and threads.same_responder(thread, name)
            and lease.waiting_for(message_key) is entry
        ):
            return not_sent()
        posted = await steering.offer(reply, person, text, message_key, load, shared.acts)
        if reply.known(message_key) == "taken":
            return "taken"
        if posted or reply.was_received(message_key):
            return "offered"
        return "queued" if reply.was_posted(message_key) else not_sent()

    async def ask(self, key: Key, intent_id: UUID) -> steering.Status:
        """What this process knows of an offer (`Platform.ask`). Waits for nothing, and may be
        repeated. While it is not certain, the reply's backend is asked in the background, and
        a later call has the answer."""
        ask = self._shared.asks.get(key)
        if ask is None or ask.intent_id != intent_id:
            return "undecided"
        ask.learn_known()
        if ask.result is None:
            self._start_question(ask)
        return ask.result or "undecided"

    def _start_question(self, ask: Ask[Thread]) -> None:
        shared, reply = self._shared, ask.reply
        if self._closing or reply is None or ask.question is not None:
            return
        if not reply.settled and shared.threads.reply(ask.thread) is reply:
            return  # Its turn still runs, and asking would end it.
        ask.question = shared.questions.start(shared.look_up(reply, ask))

        def ended(_: object) -> None:
            ask.question = None

        ask.question.add_done_callback(ended)

    def forget(self, key: Key, intent_id: UUID) -> None:
        """Drop what is known about an offer whose row was settled (`Platform.forget`)."""
        ask = self._shared.asks.get(key)
        if ask is None or ask.intent_id != intent_id:
            return
        if ask.reply is not None:  # A question to it can be under way, and must not deliver.
            ask.reply.revoke(ask.offer_key)
        if not self._shared.is_offered(key):
            self._shared.drop(ask)

    async def sweep(self, marked: Collection[Key]) -> None:
        """Drop what is kept about offers that ended some other way (`Platform.sweep`).

        A scan can be older than a mark. So a key missing from `marked` only makes its row
        worth reading; that read, under the row's lock, decides.
        """
        shared = self._shared
        for ask in [ask for ask in shared.asks.values() if ask.key not in marked]:
            if shared.is_offered(ask.key) or not (ask.reserve is None or ask.reserve.done()):
                continue
            ask.revoke()
            try:
                offered = await shared.calls.within(shared.deadline_s, shared.look(ask))
            except Exception as error:
                _failed("sweep", error, ask.key)
                continue
            if not offered and shared.asks.get(ask.key) is ask:
                self.forget(ask.key, ask.intent_id)

    def stop(self) -> None:
        """Take no message, start no turn and send no offer from now on. Cancels nothing."""
        self._shared.stopping = True

    async def close(self, *, within_s: float | None = None) -> None:
        """Let go of every thread, then wait for what is being ended; `settle_s` bounds it.

        Call it once the turn tasks were joined, and before the pass closes. With `within_s`
        everything ends by then, or when this call is cancelled: what is left is cut off as
        at `settle_s`. Without it, a cancel of this call leaves the work going.

        Then no call to the database or to a reply's backend starts any more. Those under way,
        also of a thread that was let go long ago, are cancelled, but for a transaction that
        is on its way out, and all have one moment, `_ROLLBACK_S`, to end. What is left then
        runs on by itself; it is logged and not waited for. Nor is a decision that `end`
        called off, which the pass's module lets roll back and waits for at its own close.
        """
        self.stop()
        self._closing = True
        shared = self._shared
        for lease in list(shared.leases.values()):
            lease.abandon()
        until = None if within_s is None else asyncio.get_running_loop().time() + within_s
        try:
            while shared.leavings:
                left = None if until is None else until - asyncio.get_running_loop().time()
                if left is not None and left <= 0:
                    break
                finished = {leaving.finished for leaving in shared.leavings}
                await asyncio.wait(finished, timeout=left)
        except asyncio.CancelledError:
            if within_s is not None:
                await self._cut()
            raise
        await self._cut()

    async def _cut(self) -> None:
        """End whatever the queue still does; nothing new starts after the first step."""
        shared = self._shared
        shared.calls.close()
        shared.questions.close()
        for leaving in list(shared.leavings):
            leaving.finish()
        running = set(shared.under_way)
        for reply in list(shared.replies):
            for task in reply.cut():
                _cancel(task)
                running.add(task)
        try:
            if running:
                await asyncio.wait(running, timeout=_ROLLBACK_S)
        finally:  # Also when the close itself is cancelled here.
            if stuck := [task for task in running if not task.done()]:
                committing = sum(task in _letting_go for task in stuck)
                fields = {"calls": len(stuck), "transactions": committing}
                _report("message_queue.calls_stuck", fields)


def _seq(entry: Entry[Any]) -> int:
    return entry.seq


def _in_order[Message](bag: Bag[Entry[Message]]) -> list[Entry[Message]]:
    return sorted((entry for _, entry in bag.items()), key=_seq)


def _has(bag: Bag[Entry[Any]], entry: Entry[Any]) -> bool:
    """Whether this very entry is still in the bag."""
    return (entry.key, entry) in bag.items()


def _failed(what: str, error: BaseException, key: Key | None = None) -> None:
    """The type alone: a database error can carry a message's text."""
    where: dict[str, object] = {} if key is None else {"key": [str(part) for part in key]}
    _report(f"message_queue.{what}_failed", {"error_type": type(error).__name__, **where})


def _report(event: str, fields: Mapping[str, object], *, error: bool = False) -> None:
    """Log, and go on when that fails: a broken log output must not keep a token."""
    with suppress(Exception):
        (log.error if error else log.warning)(event, **fields)
