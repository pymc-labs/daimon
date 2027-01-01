"""How a Slack mention that was admitted ends: one owner, and one ending its sender sees.

`SlackMessages` is what the periodic pass and the follow-up queue need from Slack
(`daimon.core.turn.message_endings.Platform`), and what `SlackApp` calls to write a message's
row and to tell its sender. With `slack_message_lifecycle` on the process is a writer: it
records every ending and has a queue. Otherwise it is a reader: its handlers work as in earlier
releases, and only its pass runs, for what a dead writer left behind.

`may_act` is the one question before this process offers, claims a thread, starts a turn or
starts work for one: it is not stopping, it did not lose its messages, and its last confirmed
heartbeat is fresh. What a No does not stop: storing a message that just arrived, finishing
what a card has, writing down what already happened, and, while the messages are still this
process's, the notices of a stop.

A process that lost its messages sends no notice, begins no turn and no continuation, and turns
no card into a failure, from the next time it asks (`still_ours`, after the waits of a start, a
notice and an edit). A send that Slack's client would repeat by itself is asked about again before
that (`repeats`). What it does not stop, as in earlier releases: a turn that was past its last
question can still reach its provider, one that runs goes on and shows its answer, and a reaction
can still change. It is `__main__` that then stops the process. By its own clock the loss can come
a moment before the database would say so: its rows are still its own then, and the pass or the
queue may end one, whose next owner tells the sender.

An event whose claim failed is told by the process that has it and by no later one: its receipt
counts as told before the one notice goes out, so a crash or a refusal there leaves the sender
without a word. A live notice whose channel rule cannot be read goes out, because the rule was
open on the way in; if Slack refuses it, the pass asks the rule again and may tell later.

A hand-over press that starts a turn has a row too, but nobody in the channel saw it as a
message. No later notice can be about it, so the process that received it tells the presser at
once. Today no press gets that far: the button answers in private that Daimon picks the agent.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections import OrderedDict
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Coroutine,
    Iterator,
    Mapping,
)
from contextlib import AbstractAsyncContextManager, asynccontextmanager, contextmanager, suppress
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, cast

import aiohttp
import structlog
from cryptography.fernet import InvalidToken
from daimon.adapters.slack.blockkit import notice_fields
from daimon.adapters.slack.interactions import resolve_web_client
from daimon.adapters.slack.repeats import only_while
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.message_endings import Key, MessageRows, Owed
from daimon.core.stores.slack_bot_tokens import get_slack_bot_token
from daimon.core.stores.slack_event_dedup import SLACK_ROWS, slack_events_in_scope
from daimon.core.stores.tenants import get_tenant_liveness
from daimon.core.stores.worker_ownership import OWNER_LOSS_GRACE_S, OWNER_REVIVAL_LIMIT_S
from daimon.core.turn import steering
from daimon.core.turn.message_endings import (
    Abandoned,
    CloseAborted,
    HeldKeys,
    MessagePass,
    Notice,
    within,
)
from daimon.core.turn.message_queue import Ended, Leaving, MessageQueue, Permission
from daimon.core.turn.notices import FAILED_NOTICE, REFUSED_NOTICE, UNSURE_NOTICE
from daimon.core.turn.protection import ProtectionState, protection_state
from daimon.core.turn.thread_queue import HeldThreads
from slack_sdk.errors import SlackApiError
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy import ColumnElement
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.adapters.slack.lifecycle import SlackTurnLifecycle
    from daimon.adapters.slack.runtime import SlackRuntime

log = structlog.get_logger()

#: How often the pass looks for messages nobody has.
PASS_INTERVAL_S = 30.0
#: One transaction of a handler, from checkout to commit.
STORE_S = 5.0
#: One notice, its look at the channel's rule included.
SAY_S = 8.0
#: The same for a hand-over press, which no pass repeats: long enough for the one wait that
#: Slack may ask for. A stop cuts it short.
SAY_PRESS_S = 30.0
#: The part of it the look at the rule may take.
RULE_S = 2.0
#: The pass's look at the workspace and the channel before a notice.
MAY_POST_S = 5.0
#: The ends of a stop: the queue, with at most one second more to roll back, and the pass. Less
#: when the process's own time limit leaves less.
CLOSE_QUEUE_S = 4.0
CLOSE_PASS_S = 15.0
#: What the pass gets when the close was called off, to cancel and roll back.
_CUT_SHORT_S = 1.5
#: How many messages that a workflow took are remembered for a late second event.
_TAKEN_KEPT = 1000

#: (workspace, channel, thread).
type ThreadKey = tuple[str, str, str]
type Stage = Literal["before", "committing", "committed", "carded", "over"]
type Send = Callable[[], Awaitable[object]]

_TEXTS: dict[Notice, str] = {
    "failed": FAILED_NOTICE,
    "unknown": UNSURE_NOTICE,
    "refused": REFUSED_NOTICE,
    "not_held": FAILED_NOTICE,
}


class MessagesLost(Exception):
    """A turn did not start: somebody else has one of its messages. Nothing is said; whoever
    has the message acts. Not a `DaimonError`, which a turn's failure notice would catch."""


class NotStarted(Exception):
    """A turn did not begin, because this process may start nothing any more."""


def event_address(event: dict[str, Any]) -> tuple[str, str] | None:
    """An event's own timestamp, which identifies it, and its thread's; None without a place."""
    event_ts = str(event.get("event_ts") or event.get("ts") or "")
    thread_ts = str(event.get("thread_ts") or event.get("ts") or event_ts)
    return (event_ts, thread_ts) if event.get("channel") and event_ts else None


@dataclass(eq=False)
class QueuedMention:
    """One recorded mention, from before its claim until it has ended."""

    key: Key
    event: dict[str, Any]
    team_id: str
    channel: str
    #: The thread it is answered in, and where every notice about it goes.
    thread_ts: str
    tenant_id: uuid.UUID
    web_client: AsyncWebClient
    #: It claimed the thread, so it runs first and alone.
    first: bool = False
    #: It left the queue or its turn began: nothing may say any more that it waits.
    settled: bool = False
    #: The reaction that says so, once Slack has it or may have it.
    mark: str | None = None
    #: A notice about it was sent, or refused by Slack.
    told: bool = False
    #: Gives back the token its handler holds from before the claim.
    let_go: Callable[[], None] = lambda: None
    #: What its thread's lease left behind, with it, and why.
    leaving: Leaving[ThreadKey, QueuedMention] | None = None
    left_by: Exception | None = None

    @property
    def event_ts(self) -> str:
        return str(self.key[2])

    @property
    def thread_key(self) -> ThreadKey:
        return (self.team_id, self.channel, self.thread_ts)

    @property
    def click(self) -> bool:
        """It stands for a press of the Hand over button, not for a message."""
        return bool(self.event.get("_handover_agent_id"))


@dataclass(eq=False)
class HandOver:
    """Whose the messages of one turn are while it gets its card. Only a writer has one.

    `before` until the transaction that decides them is about to commit (`committing`), then
    `committed`, and `carded` once the card's id is saved. `over` is final: whoever ends a
    hand-over does it with `finish` and acts only on the stage that returns, and every step
    after a wait goes through `advance` or looks at the stage. So a turn that ignores its
    cancel, or a commit that lands late, changes nothing any more.
    """

    mention: QueuedMention
    keys: tuple[Key, ...]
    #: Gives the keys back to the thread's lease.
    handed: Callable[[Collection[Key]], None]
    stage: Stage = "before"
    lost: frozenset[Key] = frozenset()
    #: This process may start nothing any more, and the turn gave up.
    left: bool = False
    lifecycle: SlackTurnLifecycle | None = None
    #: The card's intent, known once the card is about to go up.
    intent_id: uuid.UUID | None = None
    _revoked: bool = False
    _given: bool = False

    def advance(self, came_from: Stage, to: Stage) -> bool:
        """The only way forward; False, with nothing changed, when it is not its turn."""
        if self.stage != came_from or (came_from == "before" and self._revoked):
            return False
        self.stage = to
        return True

    def revoke(self) -> None:
        """Nobody waits for the decision any more: one that has not begun to commit never will."""
        self._revoked = True

    def finish(self) -> Stage | None:
        """End it, and say how far it was; None when somebody else has ended it already."""
        if self.stage == "over":
            return None
        stage, self.stage = self.stage, "over"
        return stage

    def give(self) -> None:
        """Somebody else has the messages from this step on."""
        if not self._given:
            self._given = True
            self.handed(self.keys)


@dataclass(frozen=True)
class Telling:
    """What became of one notice.

    `silent`: nothing may be said there. `refused`: Slack said no, so nobody saw it.
    `withheld`: this process may not say it, or not any more. `unknown`: it may have arrived.
    """

    how: Literal["sent", "silent", "refused", "withheld", "unknown"]
    error: SlackApiError | None = None

    @property
    def over(self) -> bool:
        """Whether the sender is owed nothing more."""
        return self.how in ("sent", "silent")


class Gates:
    """Keeps the two events of one message apart while a process stops.

    Slack sends `app_mention` and `message` for a text that tags the app and types its name.
    Before a stop both pass the workflow gates, and the mention check then drops one. One that
    arrives during a stop skips the gates and is stored, which must not happen when the other
    event started a workflow. So while that one is inside a gate, the late one waits for it, and
    is dropped when that takes too long: the one inside then stands for the message.
    """

    def __init__(self) -> None:
        self._asking: dict[Key, set[asyncio.Future[None]]] = {}
        self._taken: OrderedDict[Key, None] = OrderedDict()
        #: Whose other event was dropped while this one was inside a gate. Only a stop adds any.
        self._left_to_one: set[Key] = set()

    @contextmanager
    def asking(self, key: Key | None) -> Iterator[None]:
        """While one workflow gate is asked about an event; None is one that is not recorded."""
        if key is None:
            yield
            return
        over: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._asking.setdefault(key, set()).add(over)
        try:
            yield
        finally:
            over.set_result(None)
            inside = self._asking[key]
            inside.discard(over)
            if not inside:
                del self._asking[key]

    def took(self, key: Key) -> None:
        """A workflow took the message."""
        self._taken[key] = None
        while len(self._taken) > _TAKEN_KEPT:
            self._taken.popitem(last=False)

    async def taken(self, key: Key) -> bool:
        """Whether a workflow of this process took the message, once no gate is asked about it
        any more. One that is still asked after `STORE_S` counts as a yes: what it will say is
        not known. Not for the event that is inside the gate itself."""
        if inside := self._asking.get(key):
            await asyncio.wait(set(inside), timeout=STORE_S)
            if key in self._asking:
                self._left_to_one.add(key)  # In this step: the one inside asks once it is out.
                return True
        return key in self._taken

    def stands_alone(self, key: Key | None) -> bool:
        """Whether the other event of the message was dropped and left it to this one."""
        return key in self._left_to_one


def _stopped_writing() -> RuntimeError:
    return RuntimeError("the process has stopped writing messages")


def refusal_of(error: BaseException) -> Telling:
    """What a failed send says about the notice: Slack's answer is a no, unless the server
    itself failed; anything else may have arrived."""
    if isinstance(error, SlackApiError):
        status: object = getattr(error.response, "status_code", None)  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]  # slack_sdk response is untyped
        if not (isinstance(status, int) and status >= 500):
            return Telling("refused", error)
    return Telling("unknown")


def asked_to_wait(error: BaseException) -> float | None:
    """For how long Slack wants no more after this answer; None when it did not say so."""
    if not isinstance(error, SlackApiError):
        return None
    status: object = getattr(error.response, "status_code", None)  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]  # slack_sdk response is untyped
    if status != 429:
        return None
    headers = cast(Mapping[str, str], getattr(error.response, "headers", {}))  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]
    told = next((value for name, value in headers.items() if name.lower() == "retry-after"), "")
    return float(told) if told.isdecimal() else PASS_INTERVAL_S


#: What a notice's lookups and its send can raise.
SEND_ERRORS = (SlackApiError, aiohttp.ClientError, InvalidToken, SQLAlchemyError, OSError)


@dataclass(eq=False)
class SlackMessages:
    """Slack's side of the message record, for one process."""

    runtime: SlackRuntime
    threads: HeldThreads[ThreadKey]
    accepts: Callable[[ThreadKey, steering.Reply], uuid.UUID | None]
    ended: Callable[[QueuedMention, Ended], None]
    release: Callable[[ThreadKey], None]
    clock: Callable[[], float] = time.monotonic

    rows: MessageRows = field(default=SLACK_ROWS, init=False)
    #: Slack keeps no message text in the row, and no later process can read it back.
    replays: bool = field(default=False, init=False)
    me: int = field(init=False)
    #: Shared by the pass, the queue and the handlers.
    held: HeldKeys = field(default_factory=HeldKeys, init=False)
    gates: Gates = field(default_factory=Gates, init=False)
    message_pass: MessagePass = field(init=False)
    #: None in a reader. The app asks this, and nothing else, which of the two it is.
    queue: MessageQueue[ThreadKey, QueuedMention] | None = field(default=None, init=False)
    #: The turns whose card is not recorded yet.
    pending: set[HandOver] = field(default_factory=set[HandOver], init=False)
    #: Until when Slack wants no further notice of the pass, for each workspace that said so.
    _put_off: dict[str, float] = field(default_factory=dict[str, float], init=False)
    #: This process takes nothing new.
    stopping: bool = field(default=False, init=False)
    #: Nothing is sent any more, and no handler begins a write.
    _shut: bool = field(default=False, init=False)
    #: The close is over: nobody writes.
    _ended: bool = field(default=False, init=False)
    _loop: asyncio.Task[None] | None = field(default=None, init=False)
    _closing: asyncio.Task[None] | None = field(default=None, init=False)
    #: The close took its first step. A cancel before that would lose it, so the other flag
    #: tells it that its time is over.
    _close_began: bool = field(default=False, init=False)
    _cut_short: bool = field(default=False, init=False)

    def __post_init__(self) -> None:
        self.me = self.runtime.owner_key
        self.message_pass = MessagePass(self)
        if self.runtime.message_mode == "writer":
            self.queue = MessageQueue(
                self,
                self.threads,
                joined_by=self.message_pass,
                key_of=lambda mention: mention.key,
                offer_key=lambda mention: f"{mention.channel}:{mention.event_ts}",
                accepts=self.accepts,
                may_act=self.may_act,
                may_post=self.channel_rule,
                ended=self.ended,
                release=self.release,
                on_stop="fail",  # nobody can run the message later
                say_s=SAY_PRESS_S,  # `told` ends each notice at its own limit
            )

    # --- May this process act? ---

    def owns(self) -> bool:
        """Whether nobody else can have this process's messages, as far as it knows.

        Once No it stays No, whatever a later heartbeat does: others may have taken the
        messages meanwhile, and told their senders. Whoever notices sets the loss for all.
        """
        heartbeat = self.runtime.heartbeat
        if heartbeat.confirmed_at is None:
            return False  # Nothing was lost; nothing was confirmed yet either.
        if heartbeat.fresh(within_s=OWNER_REVIVAL_LIMIT_S, clock=self.clock):
            return True
        heartbeat.lost.set()
        return False

    def may_act(self) -> bool:
        """The one check before anything is offered, claimed or started."""
        return not self.stopping and self.owns()

    def may_tell(self) -> bool:
        """Whether a notice may go out. A stop alone does not forbid it."""
        return not self._shut and self.owns()

    def still_ours(self) -> bool:
        """Whether a turn may go to its provider, and a card, button or reaction may be
        changed, after a wait. A stop does not forbid it: what runs is finished. Once the
        messages are lost the card is left for the next start. A reader asks nothing, as in
        earlier releases."""
        return self.queue is None or self.may_tell()

    def may_end(self) -> bool:
        """Before a decision, and before its notice."""
        return not self.message_pass.cut_off and self.may_tell()

    def may_be_judged_dead(self, margin_s: float) -> bool:
        silent = self.runtime.heartbeat.silent_for(clock=self.clock)
        return silent > OWNER_LOSS_GRACE_S - margin_s

    # --- Writes and notices of the handlers ---

    async def write[T](
        self,
        work: Callable[[AsyncSession], Awaitable[T]],
        *,
        committing: Callable[[], None] = lambda: None,
        last: bool = False,
    ) -> T:
        """One transaction of at most `STORE_S`. One that was given up does not commit
        afterwards, unless it had sent its commit already. `committing` is called in the step
        that sends it: without that call nothing was written. After `give_up` only a `last`
        one may still begin."""
        if self._shut and not last:
            raise _stopped_writing()
        wanted = True

        async def run() -> T:
            async with self.transaction() as session:
                result = await work(session)
                if not wanted:
                    raise TimeoutError("nobody waits for this any more")
                committing()  # No await from here to the commit.
                return result

        try:
            return await within(STORE_S, self.start(run()))
        finally:
            wanted = False

    def start[T](self, transaction: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
        """Start a transaction of a handler. The pass's close cuts it and waits for its end,
        also when its caller has given it up."""
        if self.message_pass.cut_off:
            transaction.close()
            raise _stopped_writing()
        return self.message_pass.start_call(transaction)

    async def told(
        self,
        mention: QueuedMention,
        send: Send,
        *,
        still: Callable[[], bool] | None = None,
        limit_s: float | None = None,
    ) -> Telling:
        """Send one notice about a message: the one way for all of them, in `say_s` at most, or
        in what a caller has left of it.

        A channel's rule that cannot be read does not hold it back: the handler read it as
        open before it claimed the message. Nothing comes between the last check and the send.
        """
        trying = False

        def wanted() -> bool:
            return self.may_tell() and (still is None or still())

        async def work() -> Telling:
            nonlocal trying
            if await self.channel_rule(mention, limit_s=RULE_S) == "no":
                return Telling("silent")
            if not wanted():
                return Telling("withheld")
            trying = True
            with only_while(wanted):
                await send()
            return Telling("sent")

        try:
            return await within(self.say_s(mention) if limit_s is None else limit_s, work())
        except (*SEND_ERRORS, TimeoutError) as error:
            log.warning("slack.message.notice_failed", error_type=type(error).__name__)
            return refusal_of(error) if trying else Telling("withheld")

    def say_s(self, mention: QueuedMention) -> float:
        """How long the notices about a message may take, all tries together."""
        return SAY_PRESS_S if mention.click else SAY_S

    async def channel_rule(
        self, mention: QueuedMention, *, limit_s: float = MAY_POST_S
    ) -> Permission:
        """Whether the agent may post in a message's thread, for the process that handles it.

        Of the channel's rule only: whether the workspace is served was decided on the way in.
        """
        return await self._channel_rule(
            mention.tenant_id, mention.channel, mention.thread_ts, limit_s=limit_s
        )

    async def _channel_rule(
        self, tenant_id: uuid.UUID, channel: str, thread_ts: str, *, limit_s: float
    ) -> Permission:
        if not self.owns():
            return "unknown"
        look = protection_state(
            self.runtime.sessionmaker, tenant_id=tenant_id, channel_id=channel, thread_id=thread_ts
        )
        try:
            state = await within(limit_s, look)
        except (TimeoutError, ConnectionAbortedError):
            return "unknown"
        # A No closes the message for good, so one that came too late is no answer.
        if state is ProtectionState.UNKNOWN or not self.owns():
            return "unknown"
        return "yes" if state is ProtectionState.UNPROTECTED else "no"

    # --- What the pass and the queue need ---

    def transaction(self) -> AbstractAsyncContextManager[AsyncSession]:
        return self._transaction()

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[AsyncSession]:
        if self._ended:
            raise _stopped_writing()
        async with self.runtime.sessionmaker.begin() as session:
            yield session

    def in_scope(self) -> ColumnElement[bool]:
        return slack_events_in_scope()

    async def may_scan(self) -> bool:
        """Whether the pass may read on. Which workspaces it looks at is `in_scope`'s: one that
        uninstalled or is archived hides its own messages and holds up nobody else's."""
        return not self._shut and self.owns()

    async def may_post(self, row: Owed) -> Permission:
        """The one place that says who may see a notice of the pass: the thread of a message
        that the channel saw, where the agent may post. Not knowing is never a yes."""
        if not self.owns():
            return "unknown"
        if not row.extra["visible"]:
            return "no"
        if self.clock() < self._put_off.get(str(row.key[0]), 0.0):
            return "unknown"  # Slack would refuse it as well, and may then wait longer.
        try:
            return await within(MAY_POST_S, self._may_post(row))
        except Exception as error:
            log.warning("slack.message.permission_failed", error_type=type(error).__name__)
            return "unknown"

    async def _may_post(self, row: Owed) -> Permission:
        team_id, channel, _ = row.key
        tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
        tenant = await get_tenant_liveness(self.runtime.sessionmaker, tenant_id)
        async with self.runtime.sessionmaker() as session:
            token = await get_slack_bot_token(session, team_id=team_id)
        if not self.owns():
            return "unknown"
        if tenant is None or tenant.archived_at is not None or tenant.retired_at is not None:
            return "no"
        if token is None:
            return "no"
        thread_ts = str(row.extra["thread_ts"])
        return await self._channel_rule(tenant_id, channel, thread_ts, limit_s=MAY_POST_S)

    async def tell(self, row: Owed, notice: Notice) -> bool:
        if not self.may_end():
            return False

        async def work() -> bool:
            team_id, channel, _ = row.key
            client = await resolve_web_client(self.runtime, team_id=team_id)
            if client is None:
                return False
            # One try: the SDK would repeat it without asking again whether it may be sent, and
            # one that has no answer may have arrived. The pass's next round is the retry.
            client.retry_handlers = []
            if await self.may_post(row) != "yes" or not self.may_end():
                return False
            await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk kwargs
                channel=channel, thread_ts=row.extra["thread_ts"], **notice_fields(_TEXTS[notice])
            )
            return True

        try:
            return await within(SAY_S, work())
        except (*SEND_ERRORS, TimeoutError) as error:
            log.warning("slack.message.notice_failed", error_type=type(error).__name__)
            if (wait_s := asked_to_wait(error)) is not None:
                self._put_off[str(row.key[0])] = self.clock() + wait_s
            return False

    async def ask(self, row: Owed) -> steering.Status:
        if self.queue is None or row.marked is None:
            return "undecided"
        return await self.queue.ask(row.key, row.marked)

    def forget(self, row: Owed) -> None:
        if self.queue is not None and row.marked is not None:
            self.queue.forget(row.key, row.marked)

    async def sweep(self, marked: Collection[Key]) -> None:
        if self.queue is not None:
            await self.queue.sweep(marked)

    def replayable(self, row: Owed) -> bool:
        return False

    async def replay(self, row: Owed) -> bool:
        return False

    # --- The life of the process ---

    def start_pass(self) -> None:
        """Run the pass from now on, in both modes; a second call does nothing."""
        if self._loop is None and not self.stopping:
            self._loop = asyncio.create_task(self._run_pass(), name="slack.message-pass")

    async def _run_pass(self) -> None:
        while not self.stopping:
            try:
                await self.message_pass.run_once()
            except Exception as error:
                log.warning("slack.message_pass_failed", error_type=type(error).__name__)
            await asyncio.sleep(PASS_INTERVAL_S)

    def stop(self) -> None:
        """Take nothing new from this step on. Cancels no turn and is safe to repeat."""
        self.stopping = True
        self.message_pass.freeze()
        if self._loop is not None:
            self._loop.cancel()  # The rows of a round are tasks of their own.
        if self.queue is not None:
            self.queue.stop()

    def in_background(self, work: Coroutine[Any, Any, object], *, limit_s: float = SAY_S) -> None:
        """Run a small piece of work, at most `limit_s`, that a stop still waits for."""

        async def run() -> None:
            try:
                await within(limit_s, work)
            except Exception as error:
                log.warning("slack.message.work_failed", error_type=type(error).__name__)

        task = asyncio.create_task(run())
        self.message_pass.join_at_close(task)  # Which also keeps a reference to it.

    def give_up(self) -> None:
        """The process closes its clients next: send nothing from this step on, begin no write
        of a handler, and cut short whatever still ends. The close still records what it has
        left; `close` waits for that."""
        self.stop()
        self._shut = True
        self._hurry_close()

    def _hurry_close(self) -> None:
        """Cut short what the close still waits for. It runs in any case, also when it has not
        begun: nothing else closes the queue and the pass."""
        self._cut_short = True
        if self._closing is not None and self._close_began:
            self._closing.cancel()

    async def close(self) -> None:
        """End what is left, once every turn and handler was joined; the clients still work.

        There is one close: every caller waits for its end, however often it is cancelled. A
        cancel reaches the close: what is still under way is then cut, and the caller waits the
        moment that takes. Afterwards nothing here writes or sends.
        """
        self.stop()
        if self._closing is None:
            self._closing = asyncio.create_task(self._close(), name="slack.messages-close")
        cancelled: asyncio.CancelledError | None = None
        while not self._closing.done():
            try:
                await asyncio.wait({self._closing})
            except asyncio.CancelledError as error:
                cancelled = error
                self._hurry_close()
        if cancelled is not None:
            raise cancelled

    async def _close(self) -> None:
        """Raises nothing: what calls this still has clients to close. A cancel only takes its
        time away."""
        self._close_began = True
        called_off = self._cut_short
        try:
            try:
                if self.queue is not None:
                    limit_s = 0.0 if called_off else CLOSE_QUEUE_S
                    await self.queue.close(within_s=self._at_most(limit_s))
            except asyncio.CancelledError:
                called_off = True  # The pass is cut as well, and gives its tokens back.
            except Exception as error:
                log.warning("slack.message_queue_close_failed", error_type=type(error).__name__)
            # Cut short it gets its moment in any case: the owner key goes back next.
            cut_s = min(_CUT_SHORT_S, self.runtime.stop_clock.left())
            await self._close_pass(cut_s if called_off else self._at_most(CLOSE_PASS_S))
        finally:
            self._shut = self._ended = True

    def _at_most(self, limit_s: float) -> float:
        return min(limit_s, self.runtime.stop_clock.left_to_drain())

    async def _close_pass(self, limit_s: float) -> None:
        """Close the pass, and come back once it is closed: a cancel cuts its time short, and one
        more would leave its closing task behind, so this waits for that again."""
        left: Abandoned | None = None
        try:
            while left is None:
                try:
                    left = await self.message_pass.close(within_s=limit_s)
                except CloseAborted as aborted:
                    left = aborted.left
                except asyncio.CancelledError:
                    continue
            if left.unrecorded or left.rows or left.calls:
                log.warning(
                    "slack.messages.close_abandoned",
                    unrecorded=left.unrecorded,
                    rows=left.rows,
                    calls=left.calls,
                )
        except Exception as error:
            log.warning("slack.message_pass_close_failed", error_type=type(error).__name__)
        finally:
            if self._loop is not None:  # Cancelled long ago.
                with suppress(asyncio.CancelledError):
                    await asyncio.wait({self._loop}, timeout=_CUT_SHORT_S)
