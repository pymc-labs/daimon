"""Finishing admitted chat messages: decide, act, confirm.

A message's row says what its sender is still owed (`daimon.core.stores.message_endings`).
A handler ends its own messages with `end` or `start_live_failure`. `MessagePass`,
run periodically, finishes what no task of this process holds any more and what a dead process
left behind. A platform supplies `Platform`: its table, how it sends, and what it may replay.

`HeldKeys` is how the pass tells a message that is still being processed from a stranded one.
A decision, and later its confirmation, is a short transaction of its own, and none is open
across a send. Only a live failure is recorded and confirmed in one: it is told first.
"""

from __future__ import annotations

import asyncio
import math
import weakref
from collections import Counter, deque
from collections.abc import (
    Awaitable,
    Callable,
    Collection,
    Coroutine,
    Generator,
    ItemsView,
    Iterator,
    Mapping,
)
from contextlib import AbstractAsyncContextManager, contextmanager, nullcontext, suppress
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any, Literal, NamedTuple, Protocol, cast
from uuid import UUID

import structlog
from daimon.core.db_transient import database_failure_passes
from daimon.core.stores.message_endings import (
    Key,
    MessageRows,
    Now,
    Owed,
    adopt,
    clear_offer,
    clear_stamp,
    confirm,
    database_time,
    decide,
    expire,
    fail_dead,
    live_failure,
    record_taken,
    restore_stamp,
    scan,
    silence,
    stamp,
    standing,
    still_owed,
    still_waiting,
    take_over,
    uncertain,
)
from daimon.core.stores.message_workers import others_alive
from sqlalchemy import ColumnElement, and_
from sqlalchemy.ext.asyncio import AsyncSession

__all__ = [
    "Abandoned",
    "Bag",
    "CloseAborted",
    "HeldKeys",
    "MessagePass",
    "Notice",
    "Owed",
    "Platform",
    "Say",
    "cancel_once",
    "end",
    "start_live_failure",
    "within",
]

log = structlog.get_logger(__name__)


def _report(event: str, *, error: bool = False, **fields: object) -> None:
    """Log, and go on when that fails: a broken log output must not cost anybody a notice."""
    with suppress(Exception):
        (log.error if error else log.warning)(event, **fields)


#: What the pass tells a sender. `failed`: the message was not handled. `unknown`: it may not
#: have been, so send it again if no answer came. `refused`: a general refusal, since the
#: original wording and audience are not stored. `not_held`: it was not kept and is too old to
#: run again, so send it again.
Notice = Literal["failed", "unknown", "refused", "not_held"]

#: A handler's own way to tell a failure, given the wording; True when it was delivered.
Say = Callable[[Literal["failed", "uncertain"]], Awaitable[bool]]


class HeldKeys:
    """Which messages a task of this process still has, as a count of tokens per key.

    A token exists only inside `hold` or as membership of a `Bag`.
    """

    def __init__(self) -> None:
        self._tokens: Counter[Key] = Counter()

    @contextmanager
    def hold(self, key: Key) -> Generator[None]:
        _take(self._tokens, key)
        try:
            yield
        finally:
            _give_back(self._tokens, key)

    def held(self, key: Key) -> bool:
        return key in self._tokens

    def held_by_others(self, key: Key) -> bool:
        """For a caller that holds exactly one token of `key`: whether anybody else has one."""
        return self._tokens[key] > 1

    def bag(self) -> Bag[Any]:
        return Bag(self._tokens)


class Bag[V]:
    """An ordered container of messages that holds one token for each key in it."""

    def __init__(self, tokens: Counter[Key]) -> None:
        self._tokens = tokens
        self._values: dict[Key, V] = {}

    def put(self, key: Key, value: V) -> None:
        """Add a message, or replace the value of one already here."""
        if key not in self._values:
            _take(self._tokens, key)
        self._values[key] = value

    def pop(self, key: Key) -> V:
        value = self._values.pop(key)
        _give_back(self._tokens, key)
        return value

    def move_to(self, other: Bag[V]) -> None:
        """Move everything at once; each key is held by `other` before it leaves here."""
        if other is self:
            return
        for key, value in list(self._values.items()):
            other.put(key, value)
            self.pop(key)

    def clear(self) -> None:
        for key in list(self._values):
            self.pop(key)

    def items(self) -> ItemsView[Key, V]:
        return self._values.items()

    def __len__(self) -> int:
        return len(self._values)

    def __contains__(self, key: Key) -> bool:
        return key in self._values


def _take(tokens: Counter[Key], key: Key) -> None:
    tokens[key] += 1


def _give_back(tokens: Counter[Key], key: Key) -> None:
    tokens[key] -= 1
    if not tokens[key]:
        del tokens[key]


class Platform(Protocol):
    """What one platform supplies. `Owed` is the row as the pass read it, before its writes.

    A round never cancels a row, so every async method here except `sweep` and `may_scan` must
    end by itself.
    `MessagePass.close` does cancel what is still under way when its time is up, so each must
    also tolerate that, and let the cancellation through. After any wait of its own a method
    that sends or starts something must look again at whether it still may: the pass looks
    only before it calls.
    """

    rows: MessageRows
    #: This process's owner key.
    me: int
    held: HeldKeys
    #: Whether a waiting message can be run again from its stored inbound.
    replays: bool

    def transaction(self) -> AbstractAsyncContextManager[AsyncSession]:
        """A READ COMMITTED transaction that commits on a clean exit."""
        ...

    def in_scope(self) -> ColumnElement[bool]:
        """The rows this process's pass may look at.

        Called inside a transaction: no I/O, and always the same number of bind parameters.
        """
        ...

    async def may_scan(self) -> bool:
        """Whether the round may go on, asked before it reads each page of messages.

        On a no, an error or no answer in time it ends; the next one starts at the beginning.
        May be cancelled.
        """
        ...

    async def may_post(self, row: Owed) -> Literal["yes", "no", "unknown"]: ...

    async def tell(self, row: Owed, notice: Notice) -> bool:
        """Send one notice. True only when the platform accepted it; a failed send is False.

        Go by `notice`: a message the pass has just decided can still read as waiting in `row`,
        and after a further look at it `ending` and `decided_at` are those of that look.
        """
        ...

    async def ask(self, row: Owed) -> Literal["taken", "not_taken", "undecided"]:
        """Whether the reply behind `row.marked` took the message.

        Reads only: it is asked again until `forget`, and it ends no running reply. The answer
        is about this message and this mark: undecided when that reply is gone, or when the
        mark is another offer's.
        """
        ...

    def forget(self, row: Owed) -> None:
        """Drop the reply behind `row.marked`: the row no longer waits for its answer.

        Called for a dead owner's rows too, and for a mark that was already gone. It must not
        block: the notice is sent right after it.
        """
        ...

    async def sweep(self, marked: Collection[Key]) -> None:
        """Drop replies kept for offers that ended some other way. May be cancelled.

        Called once in a round. `marked` are my messages that its first page saw still offered.
        Missing from it is a hint only: the row itself, read under its lock, says whether its
        offer is over.
        """
        ...

    def replayable(self, row: Owed) -> bool:
        """Whether the message is still recent enough to run again: a plain check of the row's
        values, without I/O. For content it cannot read it returns no, and does not raise."""
        ...

    async def replay(self, row: Owed) -> bool:
        """Start the stored inbound again; True once a task that holds the message has it.

        On False or an error nothing was started. After any await of its own it must check
        that the process is not shutting down, before it schedules anything.
        """
        ...

    def may_act(self) -> bool:
        """Whether this process may still take work: it is not stopping, and its messages were
        not lost to another one. Asked without I/O, and under the row's lock right before a
        write starts the clock of a dead process's message or makes it this one's; on a no the
        row stays as it is. Also before a message of its own is run again, which is then left
        to the next process; it may still end its own.
        """
        ...

    def may_be_judged_dead(self, margin_s: float) -> bool:
        """Whether others may count this process as dead within `margin_s` from now.

        Judged by this process's monotonic clock, from the start of the last heartbeat
        write that committed. True when none has committed yet.
        """
        ...


async def end(
    platform: Platform,
    keys: Collection[Key],
    ending: Literal["failed", "refused"],
    *,
    say: Callable[[], Awaitable[bool]] | None,
    joined_by: MessagePass,
    deadline_s: float = 5.0,
    live: Callable[[], bool] | None = None,
) -> list[Key]:
    """End my waiting messages, then send the notice and confirm it.

    `say` sends the notice and must end by itself; None when nothing is owed. Returns the
    messages this call decided. With none, somebody else ended them and nothing is said.
    When the decision is not written within `deadline_s` or fails, the error propagates,
    nothing is said, and the pass has the messages once the caller lets go of them. Once
    told, the confirmation holds the messages and runs on when the caller is cancelled. If
    it is not written, the pass sends the notice again. `joined_by` waits for this call and
    for the confirmation when it closes, and cancels the task that called this when its time
    is up.
    `live` says, without I/O, whether the caller may still act: it is asked before the decision is
    written and again before the telling, and what was decided is then left to the pass.
    Once `joined_by` is cut off or closed this starts nothing: it raises `CancelledError`
    before the decision, and a telling that ends later is not confirmed.
    """
    rows, me = platform.rows, platform.me
    now = asyncio.get_running_loop().time
    decide_by = now() + deadline_s
    caller = asyncio.current_task()
    assert caller is not None  # A coroutine always runs in a task.
    cancels = caller.cancelling()  # A handler may call this while it handles a cancel.

    def may_write() -> bool:
        # The write's own task can get the row in the very loop step that calls it off.
        return caller.cancelling() == cancels and now() < decide_by and (live is None or live())

    async def write_delivery(told: Collection[Key]) -> None:
        try:
            await _transact(
                platform,
                joined_by,
                deadline_s,
                lambda session: confirm(session, rows, told, me=me),
            )
        except Exception as error:
            _report("message_endings.confirm_failed", error_type=type(error).__name__)

    with _under_way(joined_by, caller.cancel):
        decided = await _transact(
            platform,
            joined_by,
            deadline_s,
            lambda session: decide(
                session, rows, keys, me=me, ending=ending, shown=say is None, proceed=may_write
            ),
        )
        if not decided and now() >= decide_by:
            raise TimeoutError(f"not decided in {deadline_s:g} s")
        if not decided or say is None or (live is not None and not live()):
            return decided
        joined_by.check_not_cut_off()
        if await say() and not joined_by.cut_off:  # It may have swallowed the cancel.
            await asyncio.shield(_holding(platform, joined_by, decided, write_delivery(decided)))
        return decided


@contextmanager
def _under_way(joined_by: MessagePass, cancel: Callable[[], object]) -> Iterator[None]:
    """Have `joined_by` wait at its close until the block ends, and call `cancel` at the cut."""
    over: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    joined_by.join_at_close(over, cancel=cancel)
    with joined_by.waited_for():
        try:
            yield
        finally:
            over.set_result(None)


def start_live_failure(
    platform: Platform,
    retry: MessagePass,
    keys: Collection[Key],
    *,
    say: Say,
    commit_raised: bool,
    bodies: Mapping[Key, Any] | None = None,
    deadline_s: float = 5.0,
    say_s: float = 10.0,
) -> asyncio.Future[None]:
    """End a turn that failed after its hand-over to the card and before the card was up.

    The work runs in a task of its own that holds the messages from this call on, so the
    caller lets go of its tokens at once and awaits `asyncio.shield` of the result: a
    cancel of the caller stops neither the telling nor its record. `commit_raised` says
    that the hand-over itself is in doubt. The telling has `say_s`; what cannot be recorded
    within `deadline_s` goes to `retry`, which waits for this work when it closes. Once
    that is cut off nothing is sent, since the platform's clients are about to go: until it
    has closed the failure is kept as not told, and afterwards it is only logged. `bodies` is
    copied, nested values too.
    """
    return _holding(
        platform,
        retry,
        keys,
        _tell_then_record(
            platform,
            retry,
            list(keys),
            say=say,
            commit_raised=commit_raised,
            bodies=None if bodies is None else deepcopy(dict(bodies)),
            deadline_s=deadline_s,
            say_s=say_s,
        ),
    )


def _holding(
    platform: Platform,
    joined_by: MessagePass,
    keys: Collection[Key],
    work: Coroutine[Any, Any, None],
) -> asyncio.Task[None]:
    """Run `work` in a task that holds `keys` from now on and that `joined_by` waits for."""
    held: Bag[None] = platform.held.bag()
    for key in keys:
        held.put(key, None)
    task = _supervise(work)
    joined_by.join_at_close(task)
    # Not a `finally` in the task: one that is cancelled before it starts never gets there.
    task.add_done_callback(lambda _: held.clear())
    return task


async def _tell_then_record(
    platform: Platform,
    retry: MessagePass,
    keys: Collection[Key],
    *,
    say: Say,
    commit_raised: bool,
    bodies: Mapping[Key, Any] | None,
    deadline_s: float,
    say_s: float,
) -> None:
    """Nothing recovers a message at a card that never went up, so the telling comes first."""

    async def tell() -> bool:
        may_be_answered = platform.may_be_judged_dead(say_s + deadline_s) or (
            platform.replays and commit_raised
        )
        return await say("uncertain" if may_be_answered else "failed")

    telling: asyncio.Task[bool] | None = None
    told = False
    try:
        telling = retry.start_call(tell())
        told = await within(say_s, telling)
    except (Exception, asyncio.CancelledError) as error:
        # Cancelled in the very step in which the telling ended: what it said still counts.
        if telling is not None and telling.done() and not telling.cancelled():
            told = telling.exception() is None and telling.result()
        if not told:
            _report("message_endings.say_failed", error_type=type(error).__name__)
    if retry.cut_off:  # Its last try is about to come, and has little time.
        retry.keep_unresolved(keys, told=told, bodies=bodies)
        return
    recorded = False
    try:
        record = _record(platform, retry, keys, told=told, bodies=bodies)
        await within(deadline_s, retry.start_call(record))
        recorded = True
    except Exception as error:
        _report("message_endings.record_failed", error_type=type(error).__name__)
    finally:  # Also when this task is cancelled: the pass must still learn what was told.
        if not recorded:
            retry.keep_unresolved(keys, told=told, bodies=bodies)


async def _record(
    platform: Platform,
    retry: MessagePass,
    keys: Collection[Key],
    *,
    told: bool,
    bodies: Mapping[Key, Any] | None,
    final: bool = False,
) -> None:
    """Record a live failure, and that it was told, in one transaction."""
    rows, me = platform.rows, platform.me

    async def work(session: AsyncSession) -> None:
        # Told, the confirmation clears the body again, so there is none to write back.
        result = await live_failure(session, rows, keys, me=me, bodies=None if told else bodies)
        if told:
            retry.check_not_cut_off(final=final)
            await confirm(session, rows, result.decided, me=me)

    await _transaction(platform, retry, work, final=final)


#: The loop keeps only weak references to tasks, and these may have no other owner.
_tasks: set[asyncio.Task[Any]] = set()


def _supervise[T](work: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
    task = asyncio.create_task(work)
    _tasks.add(task)
    task.add_done_callback(_settled)
    return task


def _settled(task: asyncio.Task[Any]) -> None:
    _tasks.discard(task)
    if not task.cancelled():
        task.exception()  # Read, so that an abandoned task's error is not reported as lost.


#: The calls that `cancel_once` cancelled.
_cancelled: weakref.WeakSet[asyncio.Future[Any]] = weakref.WeakSet()

#: The transactions whose work is over, and which now commit or roll back and let go.
_leaving: set[asyncio.Future[Any]] = set()


def cancel_once(task: asyncio.Future[Any]) -> None:
    """Cancel a call, unless that would only break off its clean-up.

    That is so when this cancelled it before, and once a transaction is on its way out:
    SQLAlchemy ends a session in a task of its own, which a cancel does not stop but only
    loses sight of. Left alone, the call ends when its connection is free.
    `task.cancelling()` cannot tell: a time-out inside the call that is due in this very step
    has counted there too, and would swallow the cancel that was then left out.
    """
    if task not in _cancelled and task not in _leaving:
        _cancelled.add(task)
        task.cancel()


async def within[T](deadline_s: float, work: Coroutine[Any, Any, T] | asyncio.Task[T]) -> T:
    """Run one outside call in a task of its own, for at most `deadline_s`.

    At the deadline this raises `TimeoutError`, and when the caller is cancelled that
    cancellation propagates. Either way the call is cancelled but not awaited: closing its
    connection can hang on a dead socket for much longer. It may still finish its work.
    An error of the call's own passes through, so a `TimeoutError` can also be that. A call
    that is cancelled from inside raises `ConnectionAbortedError`: its caller was not.
    """
    task = work if isinstance(work, asyncio.Task) else _supervise(work)
    try:
        await asyncio.wait({task}, timeout=deadline_s)
        if not task.done():
            raise TimeoutError(f"no answer in {deadline_s:g} s")
    finally:
        cancel_once(task)
    if task.cancelled():
        raise ConnectionAbortedError("the call was cancelled from inside")
    return task.result()


async def _transact[T](
    platform: Platform,
    joined_by: MessagePass,
    deadline_s: float,
    work: Callable[[AsyncSession], Awaitable[T]],
) -> T:
    """Run `work` in a transaction of its own, from checkout to commit within `deadline_s`."""
    return await within(
        deadline_s, joined_by.start_call(_transaction(platform, joined_by, work, final=False))
    )


async def _transaction[T](
    platform: Platform,
    joined_by: MessagePass,
    work: Callable[[AsyncSession], Awaitable[T]],
    *,
    final: bool,
) -> T:
    """One transaction, in a task of its own. Cut off at its checkout, it runs nothing."""
    task = asyncio.current_task()
    assert task is not None  # A coroutine always runs in a task.
    try:
        joined_by.check_may_run(final=final)
        async with platform.transaction() as session:
            try:
                joined_by.check_may_run(final=final)
                return await work(session)
            finally:
                _leaving.add(task)
    finally:
        _leaving.discard(task)


@dataclass(frozen=True, eq=False)
class _Unresolved:
    """The messages of one live failure whose record could not be written."""

    keys: Bag[None]
    told: bool
    bodies: Mapping[Key, Any] | None


def _failure(call: asyncio.Task[None]) -> BaseException | None:
    """Why a call that was waited for did not prove its work; None when it did."""
    if not call.done():
        return TimeoutError("no answer in time")
    if call.cancelled():
        return ConnectionAbortedError("the call was cancelled from inside")
    return call.exception()


def _tries(batch: _Unresolved) -> int:
    """How many tries a batch can take in the last ones: its own, then one for each message."""
    return 1 if len(batch.keys) == 1 else 1 + len(batch.keys)


@dataclass(frozen=True)
class Abandoned:
    """What a pass left undone when it closed, counted once, for its caller to log."""

    #: Batches whose record was not proven: it failed, its answer was lost (then it may have
    #: been written), or it had no turn. One is a live failure, or one message of a failure
    #: that was split after a failed try.
    unrecorded: int
    #: Rows whose task was still at work at the cut, whether or not the cancel then ended it.
    #: Handlers' own work that was cut off is not counted.
    rows: int
    #: Calls of this pass that had been given up and had not ended when it closed:
    #: transactions still ending, `may_scan`, a sweep, a live failure's send. While there are any, a
    #: database connection may still be in use. What a row or a handler awaits itself is not
    #: among them, so 0 does not prove that every connection is free.
    calls: int = 0


class CloseAborted(RuntimeError):
    """The task that closes a pass was cancelled or failed; `left` is what it left undone.

    The pass is closed all the same: its tokens are given back and nothing starts any more. A
    record that could have been written may have had no try.
    """

    def __init__(self, left: Abandoned) -> None:
        super().__init__(f"the pass was not closed in order: {left}")
        self.left = left


class _NotSent(Exception):
    """A step of a row failed before anything was sent or handed on; the cause says how."""


class _LostMidway(Exception):
    """A statement that had to follow another found nothing, so the transaction is rolled back.

    Each statement asks anew whether this process counts as alive, and that can end between two.
    """


class _InOtherHands(Exception):
    """Somebody else in this process has the row's message now, so its visit is over."""


#: What one step of a visit came to. `over`: the row needs nothing more in this round. `acted`:
#: it was changed and may need another step. `nothing`: a write or a look matched nothing, so
#: the row is not as it was read; an earlier try of this visit may have committed late.
_Went = Literal["over", "acted", "nothing"]

#: The pause before the next step after a failure, or after `nothing` twice in a row; it doubles
#: up to the second.
_AGAIN_S, _AGAIN_AT_MOST_S = 1.0, 5.0
#: The end of a close with a time limit, kept for the last try of the unrecorded failures.
#: Also what is left of a close once a caller of it is cancelled.
_LAST_TRIES_S = 1.5
#: The part of it that cancelled work may take to end.
_CANCEL_S = 0.5


class _Began(NamedTuple):
    """The bound of a round's pages, and the other processes that its first transaction found
    alive right after."""

    at: datetime
    others: Collection[int]


class MessagePass:
    """The periodic pass of one process over one platform's messages."""

    def __init__(
        self,
        platform: Platform,
        *,
        window_s: float = 600.0,
        deadline_s: float = 5.0,
        row_s: float = 60.0,
        page_rows: int = 200,
    ) -> None:
        if page_rows < 1:
            raise ValueError("page_rows must be at least 1")
        self._platform = platform
        self._window_s = window_s
        self._deadline_s = deadline_s
        self._row_s = row_s
        self._page_rows = page_rows
        #: For each row under a visit, the starts of its window for which that stays open: the
        #: one its page found open, and those that the visit wrote.
        self._open: dict[Key, set[datetime]] = {}
        #: The page that the round reads, or what comes before it, for its log.
        self._page = 1
        self._unresolved: list[_Unresolved] = []
        self._running = False
        self._freeze = asyncio.Event()
        self._closed = False
        self._cut_off = False
        #: One drain of the retry list at a time.
        self._retrying = asyncio.Lock()
        #: The rows still being worked on, and the handlers' work that still tells or records.
        self._rows: set[asyncio.Task[None]] = set()
        self._joined: dict[asyncio.Future[Any], Callable[[], object]] = {}
        #: Every outside call under way that the cut must reach in the same step.
        self._calls: set[asyncio.Task[Any]] = set()
        #: The one task that closes this pass, whoever asks for it, and when it must be over.
        self._closing: asyncio.Task[None] | None = None
        self._close_by = math.inf
        self._rows_at_cut = 0
        self._left: Abandoned | None = None
        #: The tasks inside a platform call of a row or inside `end`: a close waits for them.
        self._inside: set[asyncio.Task[Any]] = set()
        #: Done, and replaced, when a limit has moved: every wait of the pass then looks again.
        self._moved: asyncio.Future[None] | None = None

    @property
    def closed(self) -> bool:
        """Whether there is no later round to record anything."""
        return self._closed

    @property
    def _frozen(self) -> bool:
        return self._freeze.is_set()

    @property
    def cut_off(self) -> bool:
        """Whether `close` has stopped waiting, or is over: nothing may start any more."""
        return self._cut_off

    def check_not_cut_off(self, *, final: bool = False) -> None:
        """Raise `CancelledError` once nothing may start any more.

        A `final` try of a record may still start after the cut, until the pass has closed.
        """
        if self._closed or (self._cut_off and not final):
            raise asyncio.CancelledError("the pass is closing")

    def check_may_run(self, *, final: bool) -> None:
        """For a transaction under way: the same, and a `final` one needs time that is left."""
        self.check_not_cut_off(final=final)
        if final and asyncio.get_running_loop().time() >= self._close_by:
            raise asyncio.CancelledError("the time to close is over")

    def start_call[T](
        self, work: Coroutine[Any, Any, T], *, final: bool = False
    ) -> asyncio.Task[T]:
        """Start an outside call that the cut cancels; refuse to once nothing may start.

        The cut cancels the call itself and not only its caller, whose own cancel would reach
        the call some steps of the loop later.
        """
        try:
            self.check_not_cut_off(final=final)
        except asyncio.CancelledError:
            work.close()
            raise
        call = _supervise(work)
        self._calls.add(call)
        call.add_done_callback(self._calls.discard)
        return call

    def join_at_close(
        self, work: asyncio.Future[Any], *, cancel: Callable[[], object] | None = None
    ) -> None:
        """Have `close` wait for work under way, which must end by itself.

        At the cut it calls `cancel`, by default the work's own.
        """
        self._joined[work] = cancel or work.cancel
        work.add_done_callback(lambda done: self._joined.pop(done, None))

    @contextmanager
    def waited_for(self) -> Iterator[None]:
        """Mark the current task, until the block ends, as one that may not call `close`."""
        task = asyncio.current_task()
        assert task is not None  # Only coroutines come here.
        if task in self._inside:
            yield
            return
        self._inside.add(task)
        try:
            yield
        finally:
            self._inside.discard(task)

    def keep_unresolved(
        self, keys: Collection[Key], *, told: bool, bodies: Mapping[Key, Any] | None
    ) -> None:
        """Take over a live failure's messages, with tokens of their own, to record it later.

        After `close` there is no later round, and they are let go of.
        """
        if self._closed:
            _report("message_endings.record_abandoned", messages=len(keys), told=told)
            return
        self._unresolved.append(self._batch(keys, told=told, bodies=bodies))

    def _batch(
        self, keys: Collection[Key], *, told: bool, bodies: Mapping[Key, Any] | None
    ) -> _Unresolved:
        bag: Bag[None] = self._platform.held.bag()
        for key in keys:
            bag.put(key, None)
        return _Unresolved(keys=bag, told=told, bodies=bodies)

    async def run_once(self) -> None:
        """One round; returns at once while another one runs. Once cut off it does nothing."""
        if self._running:
            return
        self._running = True
        try:
            await self._round()
        except TimeoutError:  # What comes before a page: a row or a sweep that hangs raises none.
            _report("message_endings.round_timed_out", page=self._page)
        except (Exception, asyncio.CancelledError) as error:
            caller = asyncio.current_task()
            if not self._cut_off or (caller is not None and caller.cancelling()):
                if isinstance(error, Exception):
                    name = type(error).__name__
                    _report("message_endings.round_failed", page=self._page, error_type=name)
                raise
        finally:
            self._running = False

    def freeze(self) -> None:
        """Start no further page, retry or replay; a running round stops after its present row.
        A read under way ends, and its rows are not visited.

        A row that pauses before another try ends at once.
        """
        self._freeze.set()

    async def close(self, *, within_s: float | None = None) -> Abandoned:
        """Finish what is running, try every unrecorded failure once more, then let go of them.

        Call it once no task will start another live failure or call `end`, and while this
        process still counts as alive. What is under way is waited for, the rows for at most
        `row_s`. Then comes the cut: the rest is cancelled, and nothing starts any more but
        the last tries. In the end it waits, for at most `deadline_s`, until every call that
        was given up has ended, so that the database can be closed.

        With `within_s` it is over by then: the cut comes 1.5 s earlier at the latest. A
        notice cut off that way stays owed, and its row's next owner sends it.

        The pass closes once, in a task of its own. Every caller waits for that task and gets
        the same result, and the earliest limit counts. When a caller is cancelled, 1.5 s are
        left from then on; the caller waits for them and is then cancelled. A second cancel
        ends its waiting at once, while the task still works within that time: call this again to
        wait for it. A closing task that is itself cancelled or fails raises `CloseAborted` for
        every caller. Work that this waits for must not call it: that raises `RuntimeError`.
        """
        caller = asyncio.current_task()
        if caller in {*self._inside, *self._rows, *self._joined, *self._calls}:
            raise RuntimeError(
                "close() waits for the work that called it; signal the task that closes the pass"
            )
        self.freeze()
        now = asyncio.get_running_loop().time
        if within_s is not None:
            self._hurry(now() + within_s)
        if self._closing is None:
            self._closing = _supervise(self._finish())
            # Not only in the task: one that is cancelled before it starts never gets there.
            self._closing.add_done_callback(lambda _: self._let_go())
        closing = self._closing
        try:
            await asyncio.wait({closing})
        except asyncio.CancelledError:
            self._hurry(now() + _LAST_TRIES_S)
            await asyncio.wait({closing})
            left = self._let_go()
            aborted = closing.cancelled() or closing.exception() is not None
            _report(
                "message_endings.close_aborted" if aborted else "message_endings.close_cancelled",
                unrecorded=left.unrecorded,
                rows=left.rows,
                calls=left.calls,
            )
            raise
        left = self._let_go()
        if closing.cancelled() or closing.exception() is not None:
            raise CloseAborted(left) from (None if closing.cancelled() else closing.exception())
        return left

    async def _finish(self) -> None:
        """Close the pass. Only the task that `close` started runs this."""
        now = asyncio.get_running_loop().time
        try:
            rows_by = now() + self._row_s
            await self._until(lambda: min(rows_by, self._close_by - _LAST_TRIES_S), self._rows)
            await self._until(lambda: self._close_by - _LAST_TRIES_S, self._joined)
            cancelled = self._cut_everything()
            cut_at = now()
            await self._until(
                lambda: cut_at + min(_CANCEL_S, (self._close_by - cut_at) / 3), cancelled
            )
            await self._retry_records(final=True)
            tried_at = now()
            await self._until(lambda: min(tried_at + self._deadline_s, self._close_by), self._calls)
        finally:
            self._let_go()

    def _let_go(self) -> Abandoned:
        """Be closed: count what is left, once, and give every token of the list back."""
        if self._left is None:
            self._closed = True
            if self._cut_off:
                self._cut()
            else:  # The closing task ended before it came to that.
                self._cut_everything()
            self._left = Abandoned(
                unrecorded=len(self._unresolved),
                rows=self._rows_at_cut,
                calls=len(self._under_way(self._calls)),
            )
            for batch in self._unresolved:
                batch.keys.clear()
            self._unresolved.clear()
        return self._left

    def _hurry(self, close_by: float) -> None:
        """Be closed by then, unless it is to be sooner already."""
        if close_by < self._close_by:
            self._close_by = close_by
            self._look_again()

    def _cut(self) -> None:
        """Let nothing start any more, and cancel every outside call in this very step."""
        self._cut_off = True
        for call in list(self._calls):
            cancel_once(call)
        self._look_again()

    def _cut_everything(self) -> set[asyncio.Future[Any]]:
        """The cut of a close: count the rows, and cancel them and the registered work too."""
        self._cut()
        working = self._under_way(self._rows)
        self._rows_at_cut = len(working)
        cancelled = working | self._under_way(self._joined)
        for work in cancelled:
            try:
                self._joined.get(work, work.cancel)()
            except (Exception, asyncio.CancelledError) as error:  # Not this task's own: no await.
                _report("message_endings.cancel_failed", error_type=type(error).__name__)
        return cancelled

    def _look_again(self) -> None:
        if self._moved is not None:
            self._moved.set_result(None)
            self._moved = None

    async def _until(self, by: Callable[[], float], work: Collection[asyncio.Future[Any]]) -> bool:
        """Wait until all of `work` is done, for as long as `by` says; whether it is.

        `by` is asked at the start and whenever a limit has moved, and can then only bring this
        wait's end forward. `work` may grow meanwhile.
        Also without any time the loop goes on for a step: a task must get its first one, or
        its cancel would lose it.
        """
        loop = asyncio.get_running_loop()
        limit = by()
        while out := self._under_way(work):
            if self._moved is None:
                self._moved = loop.create_future()
            moved = self._moved
            left = None if limit == math.inf else max(0.0, limit - loop.time())
            done, _ = await asyncio.wait(
                {*out, moved}, timeout=left, return_when=asyncio.FIRST_COMPLETED
            )
            if moved.done():
                limit = min(limit, by())
                if limit <= loop.time():
                    return not self._under_way(work)
            elif not done:
                return False
        return True

    @staticmethod
    def _under_way(work: Collection[asyncio.Future[Any]]) -> set[asyncio.Future[Any]]:
        return {one for one in work if not one.done()}

    async def _round(self) -> None:
        """Visit every message that is owed by now, oldest first, one page at a time.

        All pages have one bound on `created_at`, the moment of the first, or a steady stream
        would keep the round going for ever. What is owed is judged when its page is read: a
        message from before that moment that is committed late joins where it is ahead. What belongs
        to a process that the first page's transaction found alive is in no page, also when that
        process dies during the round: the next round has it. A window that had started by the
        bound is judged as of it: the rows of an earlier page can take longer than a window, and
        must not silence the ones behind them, up to the limit that `_still_owed` sets.
        Nothing is carried over: after a page that failed the next round starts afresh, and a
        notice behind that page whose window has closed meanwhile is then closed unsent.
        """
        self._page = 1
        is_alive, is_writer = await self._standing()
        await self._retry_records()
        began: _Began | None = None
        last: Owed | None = None
        while is_alive and await self._may_scan():
            began, page = await self._read_page(began, last)
            if last is None and not self._frozen:
                await self._sweep(page)
            await self._visit_all(page, is_writer=is_writer)
            if self._frozen or len(page) < self._page_rows:
                return
            last = page[-1]  # Read, not visited: a held row stops nobody behind it.
            self._page += 1
            is_alive, is_writer = await self._standing()

    async def _standing(self) -> tuple[bool, bool]:
        return await self._transact(lambda session: standing(session, me=self._platform.me))

    async def _may_scan(self) -> bool:
        if self._frozen:
            return False
        answer = await within(self._deadline_s, self.start_call(self._platform.may_scan()))
        return answer and not self._frozen

    async def _read_page(
        self, began: _Began | None, last: Owed | None
    ) -> tuple[_Began, list[Owed]]:
        async def read(session: AsyncSession) -> tuple[_Began, list[Owed]]:
            me = self._platform.me
            first = began or _Began(
                await database_time(session), await others_alive(session, me=me)
            )
            return first, await scan(
                session,
                self._platform.rows,
                me=me,
                scope=self._platform.in_scope(),
                window_s=self._window_s,
                as_of=first.at,
                spared=first.others,
                after=last,
                limit=self._page_rows,
            )

        return await self._transact(read)

    async def _sweep(self, found: Collection[Owed]) -> None:
        marked = {row.key for row in found if row.waiting and row.marked is not None and row.mine}
        try:
            await within(self._row_s, self.start_call(self._platform.sweep(marked)))
        except Exception as error:
            if not self._cut_off:
                _report("message_endings.sweep_failed", error_type=type(error).__name__)

    async def _visit_all(self, found: Collection[Owed], *, is_writer: bool) -> None:
        for row in found:
            if self._frozen:
                return
            if self._platform.held.held(row.key):
                continue
            # A row that hangs keeps its task and its token; the others still get their turn.
            task = _supervise(self._work_on(row, is_writer=is_writer))
            self._rows.add(task)
            task.add_done_callback(self._rows.discard)
            await asyncio.wait({task}, timeout=self._row_s)
            if not task.done():
                _report("message_endings.row_stuck", key=_named(row.key))

    async def _work_on(self, row: Owed, *, is_writer: bool) -> None:
        held = self._platform.held
        if held.held(row.key):  # Taken since the round looked, before this task started.
            return
        with held.hold(row.key):
            self._open[row.key] = set()
            if row.seen_at is not None and not row.window_closed:
                self._open[row.key].add(row.seen_at)
            try:
                await self._visit(row, is_writer=is_writer)
            finally:
                del self._open[row.key]

    async def _visit(self, row: Owed, *, is_writer: bool) -> None:
        """Take a row's steps until it needs nothing more in this round, or `row_s` is over.

        It is not left for the next round before that: the other rows of this one can outlast
        its window. Each further step starts with a new look at the row. It ends early, with
        nothing more written or sent, once anybody else in this process has the message.
        """
        now = asyncio.get_running_loop().time
        give_up_at, pause = now() + self._row_s, _AGAIN_S
        current: Owed | None = row
        went: _Went = "acted"
        while True:
            before, failed = went, False
            try:
                if current is None:
                    current = await self._step(row.key, lambda session: self._look(session, row))
                    if current is None or self._frozen:
                        return
                went = await self._one(current, is_writer=is_writer)
            except _InOtherHands:
                return
            except Exception as error:
                cause = error.__cause__ if isinstance(error, _NotSent) else error
                _report(
                    "message_endings.row_failed",
                    key=_named(row.key),
                    error_type=type(cause).__name__,
                )
                if not isinstance(error, _NotSent):
                    return
                went, failed = "acted", True
            wait = pause if failed or before == went == "nothing" else 0.0
            out_of_time = now() + wait + self._deadline_s > give_up_at
            if went == "over" or self._frozen or out_of_time:
                return
            if wait:
                with suppress(TimeoutError):
                    await asyncio.wait_for(self._freeze.wait(), wait)
                pause = min(2 * pause, _AGAIN_AT_MOST_S)
                if self._frozen:
                    return
            current = None

    async def _look(self, session: AsyncSession, before: Owed) -> Owed | None:
        """The row as it is now; None when it is not this pass's to finish, or I count as dead.

        A window that the row's page found open, or that this visit started, stays open for the
        whole visit. It is known by its start. Any other one is judged now: another process can
        have started it after the page was read, sent the notice and died.
        """
        rows, me = self._platform.rows, self._platform.me
        is_alive, _ = await standing(session, me=me)
        if not is_alive:
            return None
        this = (rows.table.c[name] == part for name, part in zip(rows.key, before.key, strict=True))
        scope = and_(self._platform.in_scope(), *this)
        found = await scan(session, rows, me=me, scope=scope, window_s=self._window_s)
        row = found[0] if found else None
        if row is not None and row.seen_at in self._open[row.key]:
            return replace(row, window_closed=False)
        return row

    async def _retry_records(self, *, final: bool = False) -> None:
        """Repeat each record call, oldest first; a batch that fails goes behind the others.

        It goes there as one batch per message, so that a bad or locked one does not hold the
        others. A round stops at the first failure that may pass, since the database may be
        down. The `final` time every batch gets its try and each of its messages one more, as
        long as there is time: none starts after that. A batch stays listed until its tokens
        are given back or its parts are listed.
        """
        async with self._retrying:
            batches = deque(self._unresolved)
            tries = sum(map(_tries, batches))
            now = asyncio.get_running_loop().time
            while batches and (now() < self._close_by if final else not self._frozen):
                batch = batches.popleft()
                call = await self._record_again(batch, tries, final=final)
                if self._closed:
                    return  # The list was let go of meanwhile.
                if self._cut_off and not final and (call.cancelled() or not call.done()):
                    return  # The close makes this try again.
                tries -= _tries(batch)
                error = _failure(call)
                if error is None:
                    batch.keys.clear()
                    self._unresolved.remove(batch)
                    continue
                size = len(batch.keys)
                parts = self._one_by_one(batch)
                self._unresolved.remove(batch)
                self._unresolved += parts
                passes = database_failure_passes(error, during_database_io=True)
                if passes:
                    _report("message_endings.record_failed", error_type=type(error).__name__)
                else:
                    _report(
                        "message_endings.record_refused",
                        error=True,
                        error_type=type(error).__name__,
                        messages=size,
                    )
                if final and len(parts) > 1:
                    batches += parts
                    tries += len(parts)
                elif passes and not final:
                    return

    async def _record_again(
        self, batch: _Unresolved, tries: int, *, final: bool
    ) -> asyncio.Task[None]:
        """One try, given up when its time is over: the call, ended or not.

        A `final` one has an even share, over the `tries` still to come, of the time left. That
        is worked out anew when the pass must close sooner.
        """
        now = asyncio.get_running_loop().time
        began = now()

        def give_up_at() -> float:
            if final:
                return min(began + self._deadline_s, now() + (self._close_by - now()) / tries)
            return now() if self._cut_off else began + self._deadline_s

        keys = [key for key, _ in batch.keys.items()]
        record = _record(
            self._platform, self, keys, told=batch.told, bodies=batch.bodies, final=final
        )
        call = self.start_call(record, final=final)
        # A round's try is waited for by a close, which has no way to cancel but the cut.
        with nullcontext() if final else _under_way(self, lambda: None):
            try:
                await self._until(give_up_at, {call})
            finally:
                cancel_once(call)
        return call

    def _one_by_one(self, batch: _Unresolved) -> list[_Unresolved]:
        """A failed batch as one per message; its tokens never leave their messages."""
        if len(batch.keys) == 1:
            return [batch]
        bodies = batch.bodies or {}
        parts = [
            self._batch(
                [key], told=batch.told, bodies={key: bodies[key]} if key in bodies else None
            )
            for key, _ in batch.keys.items()
        ]
        batch.keys.clear()
        return parts

    async def _one(self, row: Owed, *, is_writer: bool) -> _Went:
        """Take the one step that a message nobody here holds is waiting for.

        The scan is old by now. Every step starts with a write that names the state it leaves,
        or looks at the row again under its lock.
        """
        platform = self._platform
        takes_work = not row.mine or self._runs_again(row, is_writer=is_writer)
        if takes_work and not platform.may_act():
            return "over"  # Not even its clock starts: another process will finish it.

        async def start_clock(session: AsyncSession) -> bool:
            seen_at = await stamp(
                session,
                platform.rows,
                row.key,
                owner=row.owner_key,
                handled=not row.waiting,
                ending=row.ending,
                offered_intent_id=row.marked,
                decided_at=row.decided_at,
                proceed=platform.may_act if takes_work else None,
            )
            if seen_at is None:
                return False
            # Before the commit, whose answer can be lost.
            self._open[row.key].add(seen_at)
            return True

        if not row.stamped and not await self._step(row.key, start_clock):
            return "nothing"
        offer = row.marked if row.waiting else None
        # A definite answer counts for more than the clock, so mine is asked for first.
        if offer is not None and row.mine:
            answered = await self._ask(row, offer)
            if answered is not None:
                return answered
        if row.window_closed:
            return await self._window_closed(row)
        if not row.waiting:
            # One of mine that was stamped just now was read in that very state.
            if row.stamped or not row.mine:
                now = await self._still_owed(row, adopting=not row.mine)
                if not isinstance(now, Now):
                    return now
            return await self._notify(row)
        if offer is not None:  # Mine is asked again in the next round: its reply still runs.
            return "over" if row.mine else await self._decide_and_tell(row, "unknown")
        if self._runs_again(row, is_writer=is_writer):
            return await self._run_again(row)
        too_old = platform.replays and not platform.replayable(row)
        return await self._decide_and_tell(row, "not_held" if too_old else "failed")

    def _runs_again(self, row: Owed, *, is_writer: bool) -> bool:
        """Whether the row's next step is a replay. Mine too is new work then, not an ending."""
        return (
            is_writer
            and row.waiting
            and row.marked is None
            and not row.window_closed
            and self._platform.replays
            and self._platform.replayable(row)
        )

    async def _window_closed(self, row: Owed) -> _Went:
        """Close an owed notice. A message nobody handled gets one, with a window of its own."""
        platform = self._platform
        rows, me, keys, owner = platform.rows, platform.me, [row.key], row.owner_key
        if row.waiting:
            offered = row.marked is not None
            notice: Notice = "unknown" if offered else "not_held" if platform.replays else "failed"
            if not await self._step(
                row.key, lambda session: self._decide(session, row, notice, silent=False)
            ):
                return "nothing"
            if offered:
                await self._forget(row)
            return await self._notify(row, notice)
        if not await self._step(
            row.key,
            lambda session: expire(
                session,
                rows,
                keys,
                me=me,
                owner=owner,
                window_s=self._window_s,
                proceed=None if row.mine else platform.may_act,
            ),
        ):
            return "nothing"
        self._expired(row.key, row.ending)
        return "over"

    async def _transact[T](self, work: Callable[[AsyncSession], Awaitable[T]]) -> T:
        return await _transact(self._platform, self, self._deadline_s, work)

    def _check_alone(self, key: Key) -> None:
        if self._platform.held.held_by_others(key):
            raise _InOtherHands

    async def _alone[T](self, key: Key, work: Callable[[AsyncSession], Awaitable[T]]) -> T:
        """A transaction of a row that commits only while nobody else here has the message.

        Every one that a visit opens goes through this, but for two that record what already
        happened: that a reply took the message, and that its notice was sent.
        """

        async def alone(session: AsyncSession) -> T:
            done = await work(session)
            # Under the row's lock: whoever decided it here still has it until that is told.
            self._check_alone(key)
            return done

        self._check_alone(key)
        return await self._transact(alone)

    async def _step[T](
        self, key: Key, work: Callable[[AsyncSession], Awaitable[T]], *, happened: bool = False
    ) -> T:
        """A transaction of a row before its send: when it fails for now, the visit goes on.

        It goes on with a new look at the row, so it does not matter whether this one committed.
        `happened`: it records what already happened, whoever has the message by now.
        """
        try:
            return await (self._transact(work) if happened else self._alone(key, work))
        except _LostMidway as error:
            raise _NotSent from error
        except Exception as error:
            if database_failure_passes(error, during_database_io=True):
                raise _NotSent from error
            raise

    async def _platform_call[T](self, call: Callable[[], Awaitable[T]]) -> T:
        """Await what a platform does for a row, unless the pass is cut off.

        It runs in a task of its own. A cancel from inside it then is a failure like any other:
        the row itself goes on, or is logged, and does not end in silence round after round. A
        cancel of the row reaches the call, and the row waits until that has ended.
        """

        async def guarded() -> T:
            self.check_not_cut_off()  # Here: the cut can fall before this task's first step.
            with self.waited_for():
                return await call()

        try:
            return await _supervise(guarded())
        except asyncio.CancelledError as error:
            task = asyncio.current_task()
            if self._cut_off or task is None or task.cancelling():
                raise
            raise ConnectionAbortedError("the call was cancelled from inside") from error

    async def _may_post(self, row: Owed) -> Literal["yes", "no", "unknown"]:
        """Ask for permission. After a failed call the visit goes on; "unknown" is an answer."""
        try:
            return await self._platform_call(lambda: self._platform.may_post(row))
        except Exception as error:
            raise _NotSent from error

    async def _forget(self, row: Owed) -> None:
        async def forget() -> None:
            self._platform.forget(row)

        try:
            await self._platform_call(forget)
        except Exception as error:
            raise _NotSent from error

    async def _still_owed(self, row: Owed, *, adopting: bool = False) -> Now | _Went:
        """My notice under its lock. One that has been owed for two windows is closed instead.

        Its window was open when it was judged, which can be a while ago: slow rows before this one
        do not silence it. This is the limit to how late that can make it: the locked read says how
        old the notice is, on the database's clock, and nothing older is sent. `adopting` makes a
        dead process's notice mine first, also one that is then closed for its age.
        """
        rows, me, keys = self._platform.rows, self._platform.me, [row.key]

        async def look(session: AsyncSession) -> tuple[Now | None, bool]:
            if adopting and not await adopt(
                session, rows, keys, me=me, owner=row.owner_key, proceed=self._platform.may_act
            ):
                return None, False
            now = await still_owed(session, rows, row.key, me=me)
            if adopting and now is None:
                raise _LostMidway
            limit = timedelta(seconds=2 * self._window_s)
            too_late = now is not None and now.age is not None and now.age > limit
            if too_late and not await expire(
                session, rows, keys, me=me, owner=me, window_s=2 * self._window_s
            ):
                raise _LostMidway
            return now, too_late

        now, too_late = await self._step(row.key, look)
        if now is None or now.seen_at is None:  # Without a clock it gets one before it is sent.
            return "nothing"
        if too_late:
            self._expired(row.key, now.ending)
            return "over"
        return now

    def _expired(self, key: Key, ending: str | None) -> None:
        _report("message_endings.expired", key=_named(key), ending=ending)

    async def _ask(self, row: Owed, offer: UUID) -> _Went | None:
        """Ask the reply my message was offered to; None when it cannot say."""
        platform = self._platform
        try:
            answer = await self._platform_call(lambda: platform.ask(row))
        except Exception as error:  # Not the row's end: its window must still be able to close.
            _report(
                "message_endings.ask_failed", key=_named(row.key), error_type=type(error).__name__
            )
            return None
        if answer == "undecided":
            return None
        rows, me = platform.rows, platform.me
        if answer == "taken":
            wrote = await self._step(
                row.key,
                lambda session: record_taken(session, rows, row.key, intent_id=offer),
                happened=True,
            )
        else:
            wrote = await self._step(
                row.key, lambda session: clear_offer(session, rows, row.key, me=me, intent_id=offer)
            )
        # Committed. A write that matched nothing found the mark gone already.
        await self._forget(row)
        if not wrote:
            return "nothing"
        return "over" if answer == "taken" else "acted"

    async def _run_again(self, row: Owed) -> _Went:
        """Replay a message. One of mine that could not start keeps its clock, so it still ends."""
        platform = self._platform
        rows, me = platform.rows, platform.me

        async def restart_clock(session: AsyncSession) -> Now | None:
            now = await still_waiting(session, rows, row.key, me=me)
            if not platform.may_act():  # Asked under the row's lock.
                return None
            # Before the hand-over: a crash after a long wait in a queue must not leave the stamp.
            return now if now and await clear_stamp(session, rows, row.key, me=me) else None

        seen_at: datetime | None = None
        if row.mine:
            now = await self._step(row.key, restart_clock)
            if now is None:
                return "nothing"
            seen_at = now.seen_at
        elif not await self._step(
            row.key,
            lambda session: take_over(
                session, rows, [row.key], me=me, owner=row.owner_key, proceed=platform.may_act
            ),
        ):
            return "nothing"

        async def hand_over() -> bool | None:  # Asked in the call's own task, right before it.
            if self._frozen:
                return None
            self._check_alone(row.key)
            return platform.may_act() and await platform.replay(row)

        try:
            started = await self._platform_call(hand_over)
        except Exception:
            await self._put_back(row, seen_at)
            raise
        if started is False:
            await self._put_back(row, seen_at)
        return "over"  # Its task has it, or the next round tries again.

    async def _put_back(self, row: Owed, seen_at: datetime | None) -> None:
        rows, me = self._platform.rows, self._platform.me
        if seen_at is not None:
            with suppress(_InOtherHands):  # Then it is not stranded, and needs no clock.
                await self._alone(
                    row.key,
                    lambda session: restore_stamp(session, rows, row.key, me=me, seen_at=seen_at),
                )

    async def _notify(self, row: Owed, notice: Notice | None = None) -> _Went:
        """Send what a decided message of mine owes, or close it where posting is forbidden.

        `notice` is the wording, by default that of the ending.
        """
        platform = self._platform
        rows, me = platform.rows, platform.me
        permission = await self._may_post(row)
        if permission == "unknown":
            return "over"
        if permission == "no":
            closed = await self._step(
                row.key, lambda session: silence(session, rows, [row.key], me=me, owner=me)
            )
            return "over" if closed else "nothing"
        # The question can take long, and the notice may have been sent or taken meanwhile.
        now = await self._still_owed(row)
        if not isinstance(now, Now):
            return now
        current = replace(row, ending=now.ending, decided_at=now.decided_at)
        return await self._tell(current, notice or cast(Notice, now.ending))

    async def _decide_and_tell(self, row: Owed, notice: Notice) -> _Went:
        """Decide a waiting message here, then tell its sender where posting is allowed."""
        permission = await self._may_post(row)
        if permission == "unknown":
            return "over"
        silent = permission == "no"
        decided = await self._step(
            row.key, lambda session: self._decide(session, row, notice, silent=silent)
        )
        if not decided:
            return "nothing"
        if notice == "unknown":
            await self._forget(row)
        return "over" if silent else await self._tell(row, notice)

    async def _decide(
        self, session: AsyncSession, row: Owed, notice: Notice, *, silent: bool
    ) -> bool:
        """Decide a waiting message and, unless `silent`, start its notice's clock with that.

        A handler's notice has none until a pass first sees it. One that I send right away must
        not get its first clock from a later round, which could then send it again at any time.
        """
        rows, me, keys, owner = self._platform.rows, self._platform.me, [row.key], row.owner_key
        ending = "refused" if silent else "failed"
        if notice == "unknown":
            decided = await uncertain(
                session,
                rows,
                keys,
                me=me,
                owner=owner,
                ending="refused" if silent else "unknown",
                shown=silent,
                proceed=None if row.mine else self._platform.may_act,
            )
        elif row.mine:
            decided = await decide(session, rows, keys, me=me, ending=ending, shown=silent)
        else:
            decided = await fail_dead(
                session,
                rows,
                keys,
                me=me,
                owner=owner,
                ending=ending,
                shown=silent,
                proceed=self._platform.may_act,
            )
        if silent or not decided:
            return bool(decided)
        now = await still_owed(session, rows, row.key, me=me)
        seen_at = now and await stamp(
            session,
            rows,
            row.key,
            owner=me,
            handled=True,
            ending=now.ending,
            offered_intent_id=row.marked,
            decided_at=now.decided_at,
        )
        if seen_at is None:
            raise _LostMidway  # Undecided again, rather than decided without a clock.
        self._open[row.key].add(seen_at)
        return True

    async def _tell(self, row: Owed, notice: Notice) -> _Went:
        """Send a notice and record its delivery; one that was not delivered stays owed."""
        platform = self._platform
        rows, me = platform.rows, platform.me

        async def tell() -> bool:  # Asked in the call's own task, right before it.
            self._check_alone(row.key)
            return await platform.tell(row, notice)

        if await self._platform_call(tell):
            await self._transact(lambda session: confirm(session, rows, [row.key], me=me))
        return "over"  # One send in a round, whatever came of it.


def _named(key: Key) -> list[str]:
    return [str(part) for part in key]
