"""A chat platform for the queue's tests: real rows, a scripted backend, and named faults.

Everything that happens is one line in `World.order`. A fault is set for the next call of a
store function (`World.faults`) or for one platform call by its line (`World.slow`):

- `raise`: it fails before it does anything;
- `hang`: it never answers, and ends when it is cancelled;
- `gate`: it goes on once `World.gate` opens;
- `stubborn`: the same, and a cancel does not stop it either;
- `slow to end`: it never answers, and once it is cancelled it ends when the gate opens;
- `lost answer`: the write commits and then raises;
- `no answer`: the write commits, and its transaction ends once the gate opens;
- `slow commit`: the write is done, its transaction commits once the gate opens, and a cancel
  does not stop it.
"""

import asyncio
from collections import Counter, defaultdict
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Generator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import ModuleType
from typing import Any, Literal
from uuid import UUID

import pytest
from daimon.core.stores.message_endings import Key, MessageRows, Owed, decide_at_card
from daimon.core.turn import message_endings, message_queue, steering
from daimon.core.turn.message_endings import HeldKeys, MessagePass, Notice
from daimon.core.turn.message_queue import Lease, Leaving, MessageQueue
from daimon.core.turn.thread_queue import HeldThreads, group_by_author
from daimon.testing.stopped_clock import StoppedClock
from sqlalchemy import Column, ColumnElement, DateTime, delete, func, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..stores.row_lock_race import backend
from ..stores.test_message_endings import (
    BODY,
    JUST_NOW,
    ME,
    OFFER,
    A,
    B,
    C,
    _clock,
    _put,
    _row,
    _table,
)
from ..stores.test_message_endings import WAITING as STAMPED_WAITING

TABLE = _table(
    "message_queue_shared",
    more=(Column("created_at", DateTime(timezone=True), server_default=func.clock_timestamp()),),
)
ROWS = MessageRows(table=TABLE, key=("scope", "id"), body="body", intent="intent_id")
THREAD = "thread"
D: Key = ("s", "d")

WAITING: dict[str, Any] = {**STAMPED_WAITING, "pass_seen_at": None}
MARKED = {**WAITING, "offered_intent_id": OFFER}
_ENDED = {**WAITING, "handled": True, "decided_at": JUST_NOW}
CARD = {**_ENDED, "ending": "card", "body": None, "intent_id": OFFER}
TAKEN = {**_ENDED, "ending": "taken", "body": None, "offered_intent_id": OFFER}
TOLD = {**_ENDED, "ending": "failed", "shown_at": JUST_NOW, "body": None}
UNTOLD = {**_ENDED, "ending": "failed", "body": BODY}
UNKNOWN = {**TOLD, "ending": "unknown", "offered_intent_id": OFFER}
#: A bound that no machine is slow enough to reach.
NEVER_S = 86_400.0
REFUSED = {**_ENDED, "ending": "refused", "shown_at": JUST_NOW, "body": None}

type Fault = Literal[
    "raise",
    "hang",
    "gate",
    "stubborn",
    "slow to end",
    "lost answer",
    "no answer",
    "slow commit",
]


class DatabaseDown(ConnectionError):
    """What a refused or lost connection raises."""


@dataclass(frozen=True, eq=False)
class Message:
    key: Key
    author: str = "ann"

    @property
    def name(self) -> str:
        return self.key[1]


async def until(condition: Callable[[], object]) -> None:
    """Let the loop run until `condition` holds, with the clock stopped or not."""

    async def holds() -> None:
        while not condition():
            await asyncio.sleep(0)

    await StoppedClock(0).finish(holds())  # Its guard is real time.


class At[T]:
    """Await `work`, and `act` when it suspends for the `at`-th time."""

    def __init__(self, work: Awaitable[T], at: int, act: Callable[[], object]) -> None:
        self._work, self._at, self._act = work, at, act
        self.suspended = 0

    def __await__(self) -> Generator[Any, Any, T]:
        steps = self._work.__await__()
        try:
            waits_for = next(steps)
            while True:
                self.suspended += 1
                if self.suspended == self._at:
                    self._act()
                try:
                    yield waits_for
                except BaseException as error:
                    waits_for = steps.throw(error)
                else:
                    waits_for = next(steps)
        except StopIteration as done:
            return done.value


class World:
    """The platform, the queue on it, and what a test scripts."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        monkeypatch: pytest.MonkeyPatch,
        since: datetime,
    ) -> None:
        self.sessions, self.since = sessions, since
        # Under a running clock no bound of the queue or the pass may fire, or a slow machine
        # would change the result.
        self.limits: dict[str, float] = {
            "deadline_s": NEVER_S,
            "say_s": NEVER_S,
            "settle_s": NEVER_S,
        }
        # What the pass and the queue ask of a platform.
        self.rows, self.me, self.held, self.replays = ROWS, ME, HeldKeys(), False
        self.order: list[str] = []
        self.faults: defaultdict[str, list[Fault | None]] = defaultdict(list)
        self.slow: dict[str, Fault] = {}
        self.gate = asyncio.Event()
        #: How many calls reached their fault, and how many transactions are open.
        self.waiting_calls = 0
        self.open = 0
        self.lock_holder = 0
        #: How many calls of a store function run now, and the most that ever did.
        self.running: Counter[str] = Counter()
        self.peak: Counter[str] = Counter()
        self.permission: Mapping[str, Literal["yes", "no", "unknown"]] = {}
        self.delivers = True
        #: Whether this process still has its messages, as the platform's own check says.
        self.owns = True
        #: How often that was asked, and which one of these a late heartbeat made a no.
        self.checks, self.refused_check = 0, 0
        #: From this check on every answer is a no.
        self.lost_from: int | None = None
        self.scoped = True
        self.ended_as: defaultdict[str, list[str]] = defaultdict(list)
        # The backend: a state per offered key, and how it answers a post.
        self.answers: dict[str, str | Exception] = {}
        #: Whether the queue was stopping when a post began, per post.
        self.posting: list[bool] = []
        self.intent: UUID | None = OFFER
        self.reports_inputs = True
        #: The replies whose turn the backend proved over: here, by answering its end.
        self.over: set[steering.Reply] = set()
        self.proves_end = True
        #: Who runs the replies, and who would answer a message that arrives now.
        self.responder: str | None = "daimon"
        self.answerer: str | None = "Daimon"
        self.lookups = 0
        # Turns: those that stop after their hand-over, and what others do instead of it.
        self.paused: dict[str, asyncio.Event] = {}
        self.up: set[str] = set()
        self.instead: dict[str, Callable[..., Awaitable[Collection[Key]]]] = {}
        self.dropped: set[str] = set()
        self.composed: list[str] = []
        self.reply: steering.Reply | None = None
        self.threads: HeldThreads[str] = HeldThreads()
        self.passes = self.new_pass()
        self.on_stop: Literal["leave", "fail"] = "fail"
        self.queue = self.new_queue()
        self.lease: Lease[str, Message] | None = None
        self.leaving: Leaving[str, Message] | None = None
        for name in ("reserve_offer", "release_offer", "record_taken", "still_offered"):
            self._watch(monkeypatch, message_queue, name)
        for name in ("decide", "confirm"):
            self._watch(monkeypatch, message_endings, name)

    def new_queue(self, **options: Any) -> MessageQueue[str, Message]:
        self.queue = MessageQueue(
            self,
            self.threads,
            joined_by=self.passes,
            key_of=lambda message: message.key,
            offer_key=lambda message: message.name,
            accepts=lambda _thread, _reply: self.intent,
            may_act=self.may_act,
            may_post=self.may_post_message,
            ended=self._ended,
            release=self._release,
            on_stop=self.on_stop,
            **{**self.limits, **options},
        )
        return self.queue

    def new_pass(self, **options: Any) -> MessagePass:
        if self.limits:
            options = {"deadline_s": NEVER_S, "row_s": 2 * NEVER_S, **options}
        self.passes = MessagePass(self, **options)
        return self.passes

    async def window_passes(self, key: Key) -> None:
        """The pass's window for this message, where one has started, is over from now on."""
        ago = TABLE.c.pass_seen_at - timedelta(minutes=11)
        async with self.sessions.begin() as session:
            await session.execute(
                update(TABLE).where(TABLE.c.id == key[1]).values(pass_seen_at=ago)
            )

    def clock_is_stopped(self) -> None:
        """Time passes only when the test says, so the real bounds hold again."""
        self.limits = {}
        self.new_pass()
        self.new_queue()

    def may_act(self) -> bool:
        self.checks += 1
        if self.lost_from is not None and self.checks >= self.lost_from:
            self.owns = False
        return self.owns and self.checks != self.refused_check

    async def may_scan(self) -> bool:
        return True

    # Faults.

    async def wait(self, fault: Fault) -> None:
        self.waiting_calls += 1
        if fault == "hang":
            await asyncio.Event().wait()
        if fault == "slow to end":
            try:
                await asyncio.Event().wait()
            finally:
                await self.gate.wait()
        while not self.gate.is_set():
            try:
                await self.gate.wait()
            except asyncio.CancelledError:
                if fault in ("gate", "no answer"):
                    raise

    def _watch(self, monkeypatch: pytest.MonkeyPatch, module: ModuleType, name: str) -> None:
        real = getattr(module, name)

        async def call(session: AsyncSession, rows: MessageRows, of: Any, **options: Any) -> Any:
            self.running[name] += 1
            self.peak[name] = max(self.peak[name], self.running[name])
            try:
                return await faulty(session, rows, of, **options)
            finally:
                self.running[name] -= 1

        async def faulty(session: AsyncSession, rows: MessageRows, of: Any, **options: Any) -> Any:
            keys = of if isinstance(of, list) else [of]
            self.order.append(f"{name} {' '.join(key[1] for key in keys)}")
            fault = self.faults[name].pop(0) if self.faults[name] else None
            if fault == "raise":
                raise DatabaseDown
            if stuck := self.slow.get(self.order[-1]):  # This statement for this message.
                if stuck == "raise":
                    raise DatabaseDown
                await self.wait(stuck)
            if fault in ("hang", "gate", "stubborn"):
                await self.wait(fault)
            result = await real(session, rows, of, **options)
            session.info["fault"] = fault
            if fault == "slow commit":
                self.lock_holder = await backend(session)
            return result

        monkeypatch.setattr(module, name, call)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSession]:
        self.open += 1
        try:
            async with self.sessions.begin() as session:
                yield session
                fault = session.info.get("fault")
                if fault == "slow commit":
                    await self.wait(fault)
            if fault == "lost answer":
                raise DatabaseDown
            if fault == "no answer":
                await self.wait(fault)
        finally:
            self.open -= 1

    async def _platform_call(self, line: str) -> None:
        """One call outside; it is in `order` once it was done."""
        await asyncio.sleep(0)
        if fault := self.slow.get(line):
            if fault == "raise":
                raise ConnectionError
            await self.wait(fault)
        self.order.append(line)

    async def asked(self, key: Key) -> steering.Status:
        """What the pass hears one round after it first asked."""
        await self.queue.ask(key, OFFER)
        await until(lambda: not self.queue._shared.questions._tasks)
        return await self.queue.ask(key, OFFER)

    def about(self, name: str) -> list[str]:
        """What happened to one message, in order: messages are ended side by side."""
        return [line for line in self.order if name in line.split()[1:]]

    # What the queue calls.

    async def may_post_message(self, message: Message) -> Literal["yes", "no", "unknown"]:
        await self._platform_call(f"may_post {message.name}")
        return self.permission.get(message.name, "yes")

    async def say(self, message: Message) -> bool:
        await self._platform_call(f"say {message.name}")
        return self.delivers

    async def hold(self, message: Message) -> None:
        await self._platform_call(f"hold {message.name}")

    def _ended(self, message: Message, how: str) -> None:
        self.order.append(f"ended {message.name} {how}")
        self.ended_as[message.name].append(how)

    def _release(self, thread: str) -> None:
        self.order.append(f"release {thread}")
        self.threads.discard(thread)

    def compose(self, messages: list[Message]) -> list[list[Message]]:
        self.composed.append(_names(messages))
        return group_by_author(
            messages,
            lambda message: None if message.name in self.dropped else message.author,
            separate=lambda _message: False,
        )

    async def run(
        self, messages: list[Message], handed: Callable[[Collection[Key]], None]
    ) -> Collection[Key]:
        names = _names(messages)
        self.order.append(f"run {names}")
        self.reply = self.open_reply()
        if self.responder is not None:  # Known once the turn was admitted, as on main.
            self.threads.set_responder(THREAD, self.responder)
        if instead := self.instead.get(names):
            return await instead(messages, handed)
        lost = await self.hand_over(messages, handed)
        if not lost:
            if names in self.paused:
                self.up.add(names)
                await self.paused[names].wait()
            await steering.settle(self.reply)
        return lost

    async def hand_over(
        self, messages: list[Message], handed: Callable[[Collection[Key]], None]
    ) -> Collection[Key]:
        keys = [message.key for message in messages]
        self.open += 1
        try:
            async with self.sessions.begin() as session:
                lost = await decide_at_card(session, ROWS, keys, me=ME, intent_id=OFFER)
        finally:
            self.open -= 1
        if not lost:
            handed(keys)
        return lost

    # The backend of a reply.

    def open_reply(self, *, reports_inputs: bool | None = None) -> steering.Reply:
        reply = steering.current.get()
        assert reply is not None and not reply.closed, "this turn was never started"
        steering.bind("ann", "s", profile="selfhosted.loop")
        if reports_inputs is None:
            reports_inputs = self.reports_inputs
        reply.open(
            "s",
            self._steer,
            self._end,
            reports_inputs=reports_inputs,
            turn_over=lambda: reply in self.over,
        )
        return reply

    async def _steer(self, _text: str, key: str, _media: object) -> str:
        self.posting.append(self.queue.stopping)
        await self._platform_call(f"post {key}")
        answer = self.answers.get(key, "queued")
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def _end(self) -> None:
        reply = steering.current.get()
        assert reply is not None
        await self._platform_call("end reply")
        if self.proves_end:
            self.over.add(reply)

    # What the pass asks of a platform.

    def in_scope(self) -> ColumnElement[bool]:
        return TABLE.c.scope == ("s" if self.scoped else "elsewhere")

    async def may_post(self, row: Owed) -> Literal["yes", "no", "unknown"]:
        return self.permission.get(row.key[1], "yes")

    async def tell(self, row: Owed, notice: Notice) -> bool:
        if not self.owns:
            return False
        await self._platform_call(f"pass tells {row.key[1]} {notice}")
        return True

    async def ask(self, row: Owed) -> steering.Status:
        assert row.marked is not None
        return await self.queue.ask(row.key, row.marked)

    def forget(self, row: Owed) -> None:
        assert row.marked is not None
        self.queue.forget(row.key, row.marked)

    async def sweep(self, marked: Collection[Key]) -> None:
        await self.queue.sweep(marked)

    def replayable(self, row: Owed) -> bool:
        return True

    async def replay(self, row: Owed) -> bool:
        await self._platform_call(f"replay {row.key[1]}")
        return True

    def may_be_judged_dead(self, margin_s: float) -> bool:
        return False

    # What a test does.

    async def put(self, *keys: Key, row: Mapping[str, Any] = WAITING) -> None:
        async with self.sessions.begin() as session:
            for key in keys:
                await _put(session, key, row, TABLE)

    async def clear(self) -> None:
        async with self.sessions.begin() as session:
            await session.execute(delete(TABLE))

    def claim(self, *messages: Message, task: asyncio.Task[Any] | None = None) -> None:
        """Claim the thread for `task` and queue its first messages, in one step."""
        self.threads.add(THREAD)
        self.lease = self.queue.own(THREAD, task=task)
        assert self.lease is not None
        for message in messages:
            assert self.add(message) == "added"

    def add(self, message: Message) -> str:
        with self.held.hold(message.key):
            return self.queue.add(THREAD, message)

    def let_go(self, **options: Any) -> Leaving[str, Message]:
        assert self.lease is not None
        self.leaving = self.lease.release(**{"say": self.say, "hold": self.hold, **options})
        return self.leaving

    async def handle(self, *messages: Message) -> None:
        """What an adapter's task does with a thread it wins."""
        self.claim(*messages)
        assert self.lease is not None
        try:
            await self.lease.drain(compose=self.compose, run=self.run)
        finally:
            self.let_go()

    def start(self, *messages: Message) -> asyncio.Task[None]:
        return asyncio.create_task(self.handle(*messages))

    async def busy(self, name: str = "a") -> asyncio.Task[None]:
        """A thread whose turn with message `name` has its card up and is running."""
        await self.put(("s", name))
        self.paused[name] = asyncio.Event()
        task = self.start(Message(("s", name)))
        await until(lambda: name in self.up)
        return task

    def offer(
        self, message: Message, load: steering.Load | None = None
    ) -> asyncio.Task[Literal["taken", "offered", "queued", "stopping"]]:
        """Queue a message and offer it, in one step, as an adapter does."""

        async def arrive() -> Literal["taken", "offered", "queued", "stopping"]:
            assert self.add(message) == "added"
            return await self.queue.offer_for_answer(
                THREAD, message.author, "more", message.name, answer=self.who_answers, load=load
            )

        return asyncio.create_task(arrive())

    async def offered(self, message: Message) -> None:
        """A message the running reply holds: marked, posted, not delivered yet."""
        await self.put(message.key)
        assert await self.offer(message) == "offered"

    async def who_answers(self) -> str | None:
        self.lookups += 1
        if fault := self.slow.get("lookup"):
            if fault == "raise":
                raise DatabaseDown
            await self.wait(fault)
        return self.answerer

    def entry_of(self, key: Key) -> str:
        """The bag of the lease that has `key`."""
        assert self.lease is not None
        found = [
            name
            for name in ("waiting", "flying", "running", "offered")
            if key in getattr(self.lease, name)
        ]
        assert len(found) <= 1
        return found[0] if found else "none"

    def known(self, key: Key) -> tuple[str | None, bool, bool] | None:
        """What is kept about an offer: its result, whether it is recorded, and revoked."""
        ask = self.queue._shared.asks.get(key)
        return None if ask is None else (ask.result, ask.recorded, ask.revoked)

    async def assert_rows(
        self, expected: Mapping[Key, Mapping[str, Any]], *, held: Collection[Key] = ()
    ) -> None:
        """The whole rows, and which of their messages somebody still holds."""
        async with self.sessions() as session:
            until_ = await _clock(session)
            found = {key: await _row(session, key, TABLE) for key in expected}
        for key, row in found.items():
            del row["created_at"]
            for name, value in expected[key].items():
                if value == JUST_NOW and row[name] is not None:
                    assert self.since <= row[name] <= until_
                    row[name] = JUST_NOW
        assert found == {key: dict(row) for key, row in expected.items()}
        assert {key for key in (*expected, A, B, C, D) if self.held.held(key)} == set(held)

    async def spend[T](self, clock: StoppedClock, work: Awaitable[T]) -> T:
        """`work`'s result, with the pauses between a reply's asks passing. No time passes
        while a transaction is open, so a slow database runs into no deadline."""
        task = asyncio.ensure_future(work)

        async def pass_time() -> None:
            while not task.done():
                await (asyncio.sleep(0) if self.open else clock.advance(0.25))

        await clock.finish(pass_time())
        return task.result()

    async def shut_down(self) -> None:
        """Let everything end, so that the next test finds no task and no connection."""
        self.gate.set()
        self.slow.clear()
        self.faults.clear()
        for paused in self.paused.values():
            paused.set()
        await self.queue.close(within_s=0)
        await until(lambda: not (self.open or message_queue._running or message_endings._tasks))
        assert self.queue._shared.slots._value == message_queue._CALLS_AT_ONCE
        # A cancelled call gives its connection back a little later, from a task of the driver.
        pool = self.sessions.kw["bind"].pool
        await until(lambda: not pool.checkedout())

    async def finished(self) -> None:
        """The leaving is done, and so is every confirmation it started."""
        assert self.leaving is not None
        await self.leaving
        await until(lambda: not self.passes._joined)


def _names(messages: Collection[Message]) -> str:
    return " ".join(message.name for message in messages)
