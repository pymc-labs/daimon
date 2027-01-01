"""What a Teams channel or group-chat message goes through, and who still has it.

Used with `teams_message_lifecycle` on (a *writer*); the periodic pass runs with it off too,
and finishes what a writer left. `TeamsMessages` is what the shared pass and queue
(`daimon.core.turn.message_endings`, `message_queue`) need to know of Teams. It also answers
the two questions every step asks in the moment it acts: `may_act` before this process takes,
offers or starts anything, and `may_send` before it says anything.

The rest are the objects a message travels in: a `Grip` from before its claim until the queue
has it, an `Arrival` in the queue, a `HandOver` on its way to its turn's card, and a `Place`
when it is run again behind other messages of its chat.
"""

from __future__ import annotations

import asyncio
import dataclasses
import uuid
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Coroutine,
    Iterator,
    Mapping,
)
from contextlib import (
    AbstractAsyncContextManager,
    AbstractContextManager,
    asynccontextmanager,
    contextmanager,
)
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal, Protocol, cast

import structlog
from daimon.adapters.teams.admissions import REPLAY_MAX_AGE, decode
from daimon.adapters.teams.identity import TeamsInbound
from daimon.adapters.teams.lifecycle import (
    HandlerRevoked,
    TeamsSender,
    TeamsTurnLifecycle,
    sending_while,
)
from daimon.core.process_owner import OwnerHeartbeat
from daimon.core.stores.message_endings import Key, MessageRows, Owed
from daimon.core.stores.teams_message_admissions import (
    TEAMS_MESSAGES,
    Claim,
    channel_rows,
    seen_by_sender_only,
)
from daimon.core.stores.worker_ownership import OWNER_LOSS_GRACE_S, OWNER_REVIVAL_LIMIT_S
from daimon.core.teams_threads import is_group_chat
from daimon.core.turn.message_endings import Bag, HeldKeys, Notice, within
from daimon.core.turn.message_queue import MessageQueue
from daimon.core.turn.notices import (
    FAILED_NOTICE,
    FORM_FAILED_NOTICE,
    REFUSED_NOTICE,
    UNSURE_NOTICE,
)
from daimon.core.turn.protection import ProtectionState
from microsoft_teams.api import MessageActivityInput, SentActivity
from pydantic import JsonValue
from sqlalchemy import ColumnElement
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

# Each bounded on its own; `tell` reads the permission and the organisation anew inside its 5 s.
CALL_S = 5.0
MAY_POST_S = 3.0
SWEEP_S = 10.0


class BatchClosed(Exception):
    """A call that ran out of time tried to take a message for a caller that is gone."""


class StartRefused(Exception):
    """This process may start nothing more: what waits is left to the next one."""


@dataclass(eq=False)
class Grip:
    """This delivery's own hold on its message, from before its claim until the queue has it.

    One bag for each: in a shared one a duplicate delivery would give back the first one's token.
    """

    bag: Bag[None]
    body: dict[str, JsonValue]
    #: Claimed while the organisation had no record yet, so there is no row.
    rowless: bool = False
    #: Run again from its stored words.
    replayed: bool = False
    #: False once the message is another owner's: the queue's, or the pass's.
    is_open: bool = True

    def let_go(self) -> None:
        self.is_open = False
        self.bag.clear()


class GripBatch:
    """The grips of several messages. Whoever made it lets go of every one it did not move."""

    def __init__(self, held: HeldKeys) -> None:
        self._held = held
        self._grips: list[tuple[Key, Grip]] = []
        self._closed = False

    def take(self, key: Key, body: dict[str, JsonValue]) -> Grip:
        if self._closed:
            raise BatchClosed
        grip = new_grip(self._held, key, body)
        self._grips.append((key, grip))
        return grip

    def find(self, key: Key) -> Grip | None:
        return next((grip for known, grip in self._grips if known == key), None)

    def move(self, grip: Grip) -> Grip:
        """From here on somebody else owns it."""
        self._grips = [(key, known) for key, known in self._grips if known is not grip]
        return grip

    def close(self) -> None:
        self._closed = True
        for _, grip in self._grips:
            grip.let_go()
        self._grips.clear()


def new_grip(held: HeldKeys, key: Key, body: dict[str, JsonValue]) -> Grip:
    bag: Bag[None] = held.bag()
    bag.put(key, None)
    return Grip(bag, body)


@dataclass(frozen=True, eq=False)
class Arrival:
    """One message in the queue: how it is handled, and how it was stored."""

    #: A typed "@<bot name>" is read as a mention here, which clears the flags that `body` keeps.
    inbound: TeamsInbound
    body: dict[str, JsonValue]


type Phase = Literal["waiting", "attempted", "committed", "recorded", "over"]


@dataclass(eq=False)
class HandOver:
    """One composed turn's messages on their way to its card.

    `waiting` until the transaction that decides them is about to commit (`attempted`), then
    `committed`, and `recorded` once the card's id is saved. `over`: nothing is left to do.
    """

    turn: TeamsInbound
    arrivals: Mapping[Key, Arrival]
    let_go: Callable[[Collection[Key]], None]
    phase: Phase = "waiting"
    lost: set[Key] = field(default_factory=set[Key])
    #: The card's intent, once `committed`, and then the card.
    intent_id: uuid.UUID | None = None
    card: TeamsTurnLifecycle | None = None
    #: The process stopped before the card was owed: the messages go to the next one.
    stopped: bool = False
    failure: asyncio.Future[None] | None = None
    _handed: bool = False

    def handed(self) -> None:
        """Another owner has the messages from this step on."""
        if not self._handed:
            self._handed = True
            self.let_go(self.arrivals.keys())

    @property
    def in_doubt(self) -> bool:
        """Whether the card is owed: the messages may be, or are, decided for it."""
        return self.phase in ("attempted", "committed")


@dataclass(eq=False)
class Place:
    """One replay's turn in its chat: over when its message has its place in the queue, or
    will never take one, and every replay before it is over too."""

    over: asyncio.Event
    before: Place | None
    #: Forget it, if it is still the chat's last.
    on_over: Callable[[Place], None]
    after: Place | None = None
    done: bool = False

    def set(self) -> None:
        self.done = True
        place: Place | None = self
        while place is not None and place.done and place.before is None and not place.over.is_set():
            place.over.set()
            place.on_over(place)
            if (follower := place.after) is not None:
                follower.before = None
            place = follower


class FormRows(Protocol):
    """How a submitted form in a channel or group chat is kept until it is answered."""

    def entered(self) -> AbstractContextManager[None]:
        """Have a stop wait for this submit."""
        ...

    def hold(self, inbound: TeamsInbound) -> Grip | None:
        """This process has the form from here on; None where no row is kept for it."""
        ...

    async def admit(self, session: AsyncSession, inbound: TeamsInbound) -> Claim: ...

    async def standing(self, inbound: TeamsInbound) -> Literal["mine", "other", "none"]:
        """What a submit whose commit failed left behind."""
        ...

    def start(self, inbound: TeamsInbound, grip: Grip) -> None:
        """Run the form's turn. Once this returns, `grip` is somebody else's."""
        ...


class HandlerSender:
    """A handler's sends, refused once the process gave its handlers up.

    Notices of the queue and the pass do not go through it: they still tell people after that.
    """

    def __init__(self, inner: TeamsSender, live: Callable[[], bool]) -> None:
        self._inner = inner
        self._live = live

    async def send(
        self, conversation_id: str, activity: MessageActivityInput, *, service_url: str | None
    ) -> SentActivity:
        if not self._live():
            raise HandlerRevoked
        with sending_while(self._live):
            return await self._inner.send(conversation_id, activity, service_url=service_url)


class SendNotice(Protocol):
    """`TeamsApp._send_notice`: one notice, True only once Teams accepted it."""

    def __call__(
        self,
        inbound: TeamsInbound,
        text: str,
        *,
        live: Callable[[], bool],
        limit_s: float = ...,
        throttled: Callable[[float], None] | None = ...,
    ) -> Awaitable[bool]: ...


class TeamsMessages:
    """The Teams side of the shared pass and queue (`message_endings.Platform`)."""

    rows: MessageRows = TEAMS_MESSAGES
    replays = True

    def __init__(
        self,
        *,
        sessionmaker: async_sessionmaker[AsyncSession],
        tenant_id: uuid.UUID,
        me: int,
        heartbeat: OwnerHeartbeat,
        stopping: Callable[[], bool],
        cut_off: Callable[[], bool],
        post_state: Callable[[str, str], Awaitable[ProtectionState]],
        typed_names_on: Callable[[str], Awaitable[bool | None]],
        send_notice: SendNotice,
        refused_now: Callable[[], Coroutine[Any, Any, bool]],
        start_replay: Callable[[TeamsInbound, Grip], bool],
    ) -> None:
        """`stopping` is true from the first instant of a stop, `cut_off` once the pass sends
        nothing more. The others are the app's own steps."""
        self.me = me
        self.held = HeldKeys()
        self.queue: MessageQueue[str, Arrival] | None = None
        self._sessionmaker = sessionmaker
        self._tenant_id = tenant_id
        self._heartbeat = heartbeat
        self._stopping = stopping
        self._cut_off = cut_off
        self._post_state = post_state
        self._typed_names_on = typed_names_on
        self._send_notice = send_notice
        self._refused_now = refused_now
        self._start_replay = start_replay
        self._open = True
        #: Until when Teams asked for no more notices, in the loop's time.
        self._quiet_until = 0.0
        self._handlers_live = True
        self._lost = False
        self._calls: set[asyncio.Task[Any]] = set()

    # --- what this process may still do ---

    def lost(self) -> bool:
        """Whether others may count this process as dead. For good once it was true: what it
        was to tell people may have been told by another process since, and a heartbeat that
        succeeds again does not show that."""
        if not self._lost and not self._heartbeat.fresh(within_s=OWNER_REVIVAL_LIMIT_S):
            self._lost = True
        return self._lost

    def may_act(self) -> bool:
        """The one check before this process claims, reclaims, offers or starts anything: it
        is not stopping, is not lost, and its last confirmed heartbeat is fresh. Asked again
        after every wait, and under the row's lock by a write."""
        return not self._stopping() and not self.lost()

    def may_send(self) -> bool:
        """Whether a notice may go out. A stop does not forbid it, a loss does."""
        return self._open and not self.lost()

    def handlers_live(self) -> bool:
        """Whether a task that works on a message may still write or send about it."""
        return self._handlers_live and self.may_send()

    @property
    def handlers_kept(self) -> bool:
        """Whether no stop has given the handlers up yet."""
        return self._handlers_live

    def require_handlers(self) -> None:
        if not self._handlers_live:
            raise HandlerRevoked

    def require_open(self) -> None:
        if not self._open:
            raise HandlerRevoked

    def revoke_handlers(self) -> None:
        """Whatever a handler still does after the cut of a stop comes to nothing."""
        self._handlers_live = False

    def shut(self) -> None:
        """The end of all of this: no transaction starts and nothing is sent any more."""
        self._handlers_live = self._open = False

    async def bounded[T](self, limit_s: float, work: Coroutine[Any, Any, T]) -> T:
        """`within`, for a call of this module's that a stop has to wait for (`calls_ended`)."""
        task = asyncio.create_task(work)
        self._calls.add(task)
        task.add_done_callback(self._calls.discard)
        return await within(limit_s, task)

    async def attempt[T](
        self, limit_s: float, work: Callable[[Callable[[], bool]], Coroutine[Any, Any, T]]
    ) -> T:
        """Run `work` for at most `limit_s`. It gets a check that is false from its deadline on,
        and from the moment this returns or raises: a call that was given up and wakes up late
        must find out that nobody waits for it, before it sends."""
        now = asyncio.get_running_loop().time
        by, wanted = now() + limit_s, [True]
        try:
            return await self.bounded(limit_s, work(lambda: wanted[0] and now() < by))
        finally:
            wanted[0] = False

    async def calls_ended(self) -> None:
        """Wait for the calls that were given up, so that their connections are free."""
        if self._calls:
            await asyncio.wait(set(self._calls))

    # --- message_endings.Platform ---

    def transaction(self) -> AbstractAsyncContextManager[AsyncSession]:
        return self._transaction()

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[AsyncSession]:
        self.require_open()
        async with self._sessionmaker.begin() as session:
            yield session

    def in_scope(self) -> ColumnElement[bool]:
        """This organisation's channel and group-chat messages."""
        return channel_rows(self._tenant_id)

    async def may_scan(self) -> bool:
        """Not for an organisation that is refused, nor in a process that was lost or shut. A
        process that keeps no records itself still finishes what one that did left behind."""
        return not await self.refused_now() and self.may_send()

    async def may_post(self, row: Owed) -> Literal["yes", "no", "unknown"]:
        if self.lost():  # Never "no", which would close the message for good.
            return "unknown"
        if asyncio.get_running_loop().time() < self._quiet_until:
            return "unknown"  # the next round after that asks anew
        try:
            answer = await self.bounded(MAY_POST_S, self._may_post(row))
        except Exception as error:
            log.warning("teams.messages.may_post_failed", error_type=type(error).__name__)
            return "unknown"
        return "unknown" if self.lost() else answer

    async def _may_post(self, row: Owed) -> Literal["yes", "no", "unknown"]:
        inbound = decode(row.body)
        channel = row.key[1] if inbound is None else inbound.channel_id
        thread = row.extra["conversation_id"] if inbound is None else inbound.thread_id
        if _raw(row).get("by_name") is True:
            on = await self._typed_names_on(channel)
            if on is None:
                return "unknown"
            if not on:
                return "no"  # a typed name asked nothing
        state = await self._post_state(channel, thread)
        if state is ProtectionState.UNKNOWN:
            return "unknown"
        return "yes" if state.may_post else "no"

    async def tell(self, row: Owed, notice: Notice) -> bool:
        raw, inbound = _raw(row), decode(row.body)
        if (sender_only := _audience(row)) is None:
            log.info("teams.notice.audience_unknown")
            return False
        if inbound is None:
            inbound = _address(row)
        # Read as a mention: a notice about a reply that nobody addressed would be withheld.
        inbound = dataclasses.replace(
            inbound, by_name=False, unprompted=False, is_targeted=sender_only
        )
        return await self._send_notice(
            inbound,
            _words(notice, form=raw.get("from_form") is True),
            live=lambda: self.may_send() and not self._cut_off(),
            limit_s=CALL_S,
            throttled=self._keep_quiet,
        )

    def _keep_quiet(self, wait_s: float) -> None:
        """Teams throttled a notice: the rest of a backlog would run into the same limit."""
        now = asyncio.get_running_loop().time()
        self._quiet_until = max(self._quiet_until, now + wait_s)
        log.warning("teams.messages.throttled", retry_after_s=wait_s)

    async def ask(self, row: Owed) -> Literal["taken", "not_taken", "undecided"]:
        # A lost process does not ask: the question can deliver the message.
        if self.queue is None or row.marked is None or self.lost():
            return "undecided"
        return await self.queue.ask(row.key, row.marked)

    def forget(self, row: Owed) -> None:
        if self.queue is not None and row.marked is not None:
            self.queue.forget(row.key, row.marked)

    async def sweep(self, marked: Collection[Key]) -> None:
        if self.queue is not None:
            await self.bounded(SWEEP_S, self.queue.sweep(marked))

    def replayable(self, row: Owed) -> bool:
        fresh = row.created_at >= datetime.now(UTC) - REPLAY_MAX_AGE
        # Who saw it must be known: an answer to a message only the bot saw is for its sender.
        return fresh and decode(row.body) is not None and _audience(row) is not None

    async def replay(self, row: Owed) -> bool:
        try:
            if await self.refused_now():
                return False
        except Exception as error:
            log.warning("teams.messages.standing_unread", error_type=type(error).__name__)
            return False
        inbound, sender_only = decode(row.body), _audience(row)
        if inbound is None or sender_only is None or not self.may_act():
            return False
        grip = new_grip(self.held, row.key, _raw(row))
        return self._start_replay(dataclasses.replace(inbound, is_targeted=sender_only), grip)

    async def refused_now(self) -> bool:
        """Whether the organisation is refused, by a fresh and bounded read."""
        return await self.bounded(CALL_S, self._refused_now())

    def may_be_judged_dead(self, margin_s: float) -> bool:
        fresh = self._heartbeat.fresh(within_s=OWNER_LOSS_GRACE_S - margin_s)
        return self._lost or not fresh


def _raw(row: Owed) -> dict[str, JsonValue]:
    """The stored words as they are, also when they no longer read as an inbound."""
    stored: object = row.body
    return cast(dict[str, JsonValue], stored) if isinstance(stored, dict) else {}


def _audience(row: Owed) -> bool | None:
    return seen_by_sender_only(row.extra["sender_only"], row.body)


def _address(row: Owed) -> TeamsInbound:
    """Where a notice goes when the stored message cannot be read."""
    conversation = str(row.extra["conversation_id"])
    return TeamsInbound(
        kind="group" if is_group_chat(conversation) else "channel",
        entra_tenant_id="",
        user_id=str(row.extra["user_id"] or ""),
        conversation_id=conversation,
        channel_id=row.key[1],
        activity_id=row.key[2],
        text="",
        service_url=None,
    )


def _words(notice: Notice, *, form: bool) -> str:
    if notice == "unknown":
        return UNSURE_NOTICE
    if notice == "refused":
        return REFUSED_NOTICE
    return FORM_FAILED_NOTICE if form else FAILED_NOTICE


@contextmanager
def entered(entries: set[asyncio.Task[Any]]) -> Iterator[None]:
    """Count the current task among those a stop waits for, until the block ends."""
    task = asyncio.current_task()
    if task is None or task in entries:
        yield
        return
    entries.add(task)
    try:
        yield
    finally:
        entries.discard(task)
