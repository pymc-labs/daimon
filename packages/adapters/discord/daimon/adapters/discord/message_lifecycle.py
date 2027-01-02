"""How a Discord message that was admitted ends: one owner, and one ending its sender sees.

`DiscordMessages` is what the periodic pass and the follow-up queue need from Discord
(`daimon.core.turn.message_endings.Platform`), and what the bot's handlers call to end a
message. With `discord_message_lifecycle` on the process is a writer: it records every ending
and has a queue. Otherwise it is a reader: its handlers work as in earlier releases, and only
its pass runs, for what a dead writer left behind.

`may_act` is the one question before this process takes a message or starts work for one: it is
not stopping, it did not lose its messages, and its last confirmed heartbeat is fresh. What a
No does not stop: storing a message that just arrived, finishing what a card has, writing down
what already happened, and, while the messages are still this process's, the notices of a stop.
Once a writer knows that it lost its messages, its requests for a notice, a mark or a failure
on a card that run under `request_guard.while_wanted` are not begun any more, and the pass, a
reader's too, begins nothing; a request already on its way can still arrive. By its own
clock the loss can be a moment before the database would say so: its rows are still its own
then, and the pass or the queue may end one, whose next owner tells the sender.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Collection, Iterable, Iterator, Mapping
from contextlib import AbstractAsyncContextManager, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID

import structlog
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.request_guard import NoLongerWanted, while_wanted
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.thread_gone import ThreadStops, stop_reason_of
from daimon.adapters.discord.thread_send import safe_thread_send
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.discord_message_admissions import DISCORD_ROWS, Mode, discord_key
from daimon.core.stores.message_endings import Key
from daimon.core.stores.worker_ownership import OWNER_LOSS_GRACE_S
from daimon.core.turn import steering
from daimon.core.turn.message_endings import (
    Bag,
    CloseAborted,
    HeldKeys,
    MessagePass,
    Notice,
    Owed,
    end,
    start_live_failure,
    within,
)
from daimon.core.turn.message_queue import Ended, Lease, MessageQueue, Permission
from daimon.core.turn.notices import FAILED_NOTICE, REFUSED_NOTICE, UNSURE_NOTICE
from daimon.core.turn.output import authorize_output
from daimon.core.turn.thread_queue import HeldThreads
from sqlalchemy import ColumnElement, Uuid, and_, any_, func, literal, not_, or_
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.ext.asyncio import AsyncSession

import discord

log = structlog.get_logger()

#: How often the pass looks for messages nobody has.
PASS_INTERVAL_S = 30.0
#: How long rows are kept from the pass for a replay that may still answer them.
HOLD_BACK_S = 300.0
#: One notice, its look at the rules and the reopening of an archived thread included.
SAY_S = 10.0
#: The queue's close, with at most one second more to roll back, and then the pass's. Both run
#: beside the card edits of a shutdown and end before Docker's 90 s.
CLOSE_QUEUE_S = 4.0
CLOSE_PASS_S = 3.0

_TEXTS: dict[Notice, str] = {
    "failed": FAILED_NOTICE,
    "unknown": UNSURE_NOTICE,
    "refused": REFUSED_NOTICE,
    "not_held": FAILED_NOTICE,
}

#: `sent`: Discord has it. `silent`: nothing may be said there, now or later. `later`: nothing
#: was sent, or nobody knows; the pass tries again.
type _Delivery = Literal["sent", "silent", "later"]


def key_of(message: discord.Message) -> Key:
    """The row of a server's message, whether it has one or not."""
    assert message.guild is not None  # Only a server's messages are admitted here.
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(message.guild.id))
    return discord_key(tenant_id, message.id)


class MessagesLost(Exception):
    """A turn did not start: somebody else has one of its messages, and acts. Nothing is said."""


class NotStarted(Exception):
    """A turn did not begin, and nothing is said about its messages here.

    `queued`: an opening mention waits in the thread that another turn has. Otherwise this
    process may start nothing any more, and the messages wait for the queue or the next one.
    """

    def __init__(self, *, queued: bool) -> None:
        super().__init__("queued behind another turn" if queued else "the process is stopping")
        self.queued = queued


@dataclass(eq=False)
class HandOver:
    """Whose the messages of one turn are while it gets its card. Only a writer has one."""

    keys: tuple[Key, ...]
    #: Gives the keys back to the thread's lease; does nothing for an opening mention.
    handed: Callable[[Collection[Key]], None]
    #: How far the card is: its transaction is open, committed, or the card is visible too.
    stage: Literal["before", "committing", "committed", "carded"] = "before"
    lost: frozenset[Key] = frozenset()
    #: The thread the turn runs in, once there is one, and its lease when this turn took it.
    thread: discord.Thread | None = None
    lease: Lease[int, discord.Message] | None = None
    #: The message waits in another turn's thread, or for the next process.
    left: bool = False
    settled: bool = False

    def settle(self) -> None:
        """Somebody else has the messages from this step on. Runs once."""
        if not self.settled:
            self.settled = True
            self.handed(self.keys)


class HoldBack:
    """Keeps waiting rows of other processes from the pass until it is opened."""

    def __init__(
        self, holds: set[HoldBack], intents: frozenset[UUID] | None, limit_s: float | None
    ) -> None:
        self._holds = holds
        self._timer: asyncio.TimerHandle | None = None
        #: The card intents whose rows are kept; None keeps every waiting row.
        self.intents = intents
        holds.add(self)
        if limit_s is not None:
            self.limit(limit_s)

    def limit(self, seconds: float) -> None:
        """Open by itself after this long, whatever the work it belongs to is doing."""
        if self._timer is None and self in self._holds:
            self._timer = asyncio.get_running_loop().call_later(seconds, self.open)

    def open(self, _: object = None) -> None:
        """May be called again, and as a task's done-callback; opens nobody else's hold."""
        self._holds.discard(self)
        if self._timer is not None:
            self._timer.cancel()


class Fetched:
    """What a scan read from a channel and has not handed on yet.

    Each message has a token here, and only what is still here may be handed on. One that
    grows too old behind a long turn is let go, and this scan does not answer it any more. If
    it has a row, the pass can tell its sender; without one it gets no notice.
    """

    def __init__(
        self, held: HeldKeys, messages: Iterable[discord.Message], *, too_old_s: float
    ) -> None:
        loop, now = asyncio.get_running_loop(), datetime.now(UTC)
        self._bag: Bag[asyncio.TimerHandle] = held.bag()
        for message in messages:
            key = key_of(message)
            left = too_old_s - (now - discord.utils.snowflake_time(message.id)).total_seconds()
            self._bag.put(key, loop.call_later(max(0.0, left), self._drop, key))

    def begin(self, message: discord.Message) -> bool:
        """Whether the message may be handed on. It stays here until `done`."""
        if (timer := dict(self._bag.items()).get(key_of(message))) is None:
            return False
        timer.cancel()
        return True

    def done(self, message: discord.Message) -> None:
        self._drop(key_of(message))

    def clear(self, _: object = None) -> None:
        for key, _timer in list(self._bag.items()):
            self._drop(key)

    def _drop(self, key: Key) -> None:
        if key in self._bag:
            self._bag.pop(key).cancel()


class DiscordMessages:
    """Discord's side of the message record, for one process."""

    rows = DISCORD_ROWS
    #: Discord keeps no message text in the row; a start reads the channels instead.
    replays = False

    def __init__(
        self,
        runtime: DiscordRuntime,
        *,
        threads: HeldThreads[int],
        served: Callable[[], Mapping[UUID, discord.Guild]],
        channel_of: Callable[[int], Awaitable[object]],
        permission: Callable[[UUID, object, str], Awaitable[Permission]],
        thread_stops: ThreadStops,
        accepts: Callable[[int, steering.Reply], UUID | None],
        place_of: Callable[[discord.Message], object],
        ended: Callable[[discord.Message, Ended], None],
        release: Callable[[int], None],
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """`permission` says whether the agent may post in a place about the message with that
        id, and ends by itself. `thread_stops` knows the threads that are gone or closed. The
        rest are the queue's hooks (`MessageQueue`)."""
        self._runtime = runtime
        self._served = served
        self._channel_of = channel_of
        self._permission = permission
        self._threads = threads
        self._thread_stops = thread_stops
        self._place_of = place_of
        self._clock = clock
        self._holds: set[HoldBack] = set()
        self._loop_task: asyncio.Task[None] | None = None
        self._close_task: asyncio.Task[None] | None = None
        self.me = runtime.owner_key
        self.mode: Mode = "writer" if runtime.message_mode == "writer" else "reader"
        discord_settings = runtime.settings.discord
        #: A later process may still answer what waits, or this one what a dead one left.
        self.replays_history = (
            self.mode == "writer"
            and discord_settings is not None
            and discord_settings.startup_replay_minutes > 0
        )
        self.held = HeldKeys()
        #: This process takes nothing new.
        self.stopping = False
        #: An arriving message may still be stored, for the next process once this one stops.
        self.admitting = True
        #: Nothing is ended from here any more; what is left is the pass's and the next process's.
        self.closing = False
        self.message_pass = MessagePass(self)
        self.queue: MessageQueue[int, discord.Message] | None = None
        if self.mode == "writer":
            self.queue = MessageQueue(
                self,
                threads,
                joined_by=self.message_pass,
                key_of=key_of,
                offer_key=lambda message: str(message.id),
                accepts=accepts,
                may_act=self.may_act,
                may_post=self._may_post_about,
                ended=ended,
                release=release,
                on_stop="leave" if self.replays_history else "fail",
            )

    # --- May this process act? ---

    def owns(self) -> bool:
        """Whether nobody else can have this process's messages, as far as it knows.

        Once No it stays No, whatever a later heartbeat does: others may have taken the
        messages meanwhile, and told their senders.
        """
        heartbeat = self._runtime.heartbeat
        if heartbeat.confirmed_at is None:
            return False  # Nothing was lost; nothing was confirmed yet either.
        if heartbeat.fresh(within_s=OWNER_LOSS_GRACE_S, clock=self._clock):
            return True
        heartbeat.lost.set()
        self._runtime.ownership_lost.set()  # the same loss: the process stops at once
        return False

    async def may_scan(self) -> bool:
        """Before each page of a round. A reader finishes old debts too; a stop freezes the pass."""
        return self.owns()

    def may_say(self) -> bool:
        """Right before something is shown that no row records. A reader shows it as always."""
        return self.queue is None or self.owns()

    def may_act(self) -> bool:
        """The one check before anything is taken, offered, claimed or started."""
        return not self.stopping and self.owns()

    def may_not_start(self) -> bool:
        """For a place where a reader goes on as it always did."""
        return self.queue is not None and not self.may_act()

    def _may_end(self) -> bool:
        """Before a decision, and before its notice. A stop alone does not call these off."""
        return not self.message_pass.cut_off and self.owns()

    def may_be_judged_dead(self, margin_s: float) -> bool:
        fresh = self._runtime.heartbeat.fresh
        return not fresh(within_s=OWNER_LOSS_GRACE_S - margin_s, clock=self._clock)

    # --- Handlers ---

    @contextmanager
    def handling(self, message: discord.Message) -> Iterator[None]:
        """Keep the pass away from a message for as long as its handler runs."""
        if self.queue is None or message.guild is None:
            yield
            return
        with self.held.hold(key_of(message)):
            yield

    async def end(
        self,
        keys: Collection[Key],
        ending: Literal["failed", "refused"],
        say: Callable[[], Awaitable[bool]] | None,
    ) -> bool:
        """End messages this process claimed, then tell. False when this call ended none:
        then nothing was said, and nothing else may be said about them either."""
        if self.closing or not keys:
            return False
        try:
            return bool(
                await end(
                    self, keys, ending, say=say, joined_by=self.message_pass, live=self._may_end
                )
            )
        except Exception as error:  # The pass has them once the caller lets go.
            log.warning("discord.message.end_failed", error_type=type(error).__name__)
            return False

    def fail_live(
        self, hand: HandOver, say: Callable[[Literal["failed", "uncertain"]], Awaitable[bool]]
    ) -> asyncio.Future[None]:
        """End a turn that failed once its messages were handed over and before its card was
        up. Tells first; the work goes on by itself when the caller is cancelled."""
        return start_live_failure(
            self, self.message_pass, hand.keys, say=say, commit_raised=hand.stage == "committing"
        )

    def refuse_left(self, message: discord.Message) -> None:
        """End a message whose thread is gone, in silence, when a stop would leave it waiting:
        the next process would open a new thread for it, or write into the parent channel."""
        key = key_of(message)
        token: Bag[None] = self.held.bag()
        token.put(key, None)
        # Also while this closes: the queue's close is what calls it, before the pass's own.
        task = asyncio.ensure_future(
            end(
                self,
                [key],
                "refused",
                say=None,
                joined_by=self.message_pass,
                live=self._may_end,
            )
        )
        self.message_pass.join_at_close(task)

        def over(done: asyncio.Future[list[Key]]) -> None:
            token.clear()
            if not done.cancelled() and (error := done.exception()) is not None:
                log.warning("discord.message.end_failed", error_type=type(error).__name__)

        task.add_done_callback(over)

    async def say(
        self,
        place: discord.abc.Messageable,
        message: discord.Message,
        view: discord.ui.LayoutView,
        *,
        reply: bool = False,
        live: Callable[[], bool] | None = None,
        permission: Callable[[UUID, object, str], Awaitable[Permission]] | None = None,
    ) -> bool:
        """Send one notice about a message into the place it is handled in.

        True when it is told, and also when nothing may ever be said there; False when it has
        to be tried again. Never falls back to another place.
        """
        assert message.guild is not None
        elsewhere = getattr(place, "id", None) != message.channel.id
        work = self._deliver(
            key_of(message),
            place,
            view,
            # A reply cannot point at a message of another channel.
            reference=_reference(message.id, message.channel.id, message.guild.id)
            if reply and not elsewhere
            else None,
            live=live or self._may_end,
            # The pass would find a rule against posting in the message's own channel by
            # itself. Of a rule in the thread an opening mention was sent to it knows nothing.
            no_is_final=elsewhere,
            permission=permission or self._permission,
        )
        return await self._bounded(work) != "later"

    async def _bounded(self, work: Any) -> _Delivery:  # noqa: ANN401
        try:
            return await within(SAY_S, work)
        except Exception as error:
            log.warning("discord.message.notice_failed", error_type=type(error).__name__)
            return "later"

    async def _deliver(
        self,
        key: Key,
        place: discord.abc.Messageable,
        view: discord.ui.LayoutView,
        *,
        reference: discord.MessageReference | None,
        live: Callable[[], bool],
        no_is_final: bool,
        permission: Callable[[UUID, object, str], Awaitable[Permission]],
    ) -> _Delivery:
        """One look at the rules, and one send right after it with no wait between. The send
        after an archived thread was reopened is preceded by the same look. The part of it that
        needs no wait is asked again before every request, as discord.py waits and repeats."""
        tenant_id, message_id = key
        place_id = int(getattr(place, "id", 0))
        refusal: _Delivery = "later"

        def is_stopped() -> bool:
            # A thread opened on a message has that message's id.
            return self._stopped_thread(place_id) or self._stopped_thread(int(message_id))

        async def may_send() -> bool:
            nonlocal refusal
            refusal = "later"
            if not self.owns():  # Not even "silent": the message may be another process's.
                return False
            if is_stopped():
                refusal = "silent"
                return False
            allowed = await permission(tenant_id, place, message_id)
            if allowed != "yes":
                refusal = "silent" if allowed == "no" and no_is_final else "later"
                return False
            await authorize_output()
            if is_stopped():
                refusal = "silent"
                return False
            refusal = "later"
            return live() and self.owns()

        held_back = False

        async def may_send_again() -> bool:
            nonlocal held_back
            held_back = not await may_send()
            return not held_back

        if not await may_send():
            return refusal
        # A "closed" that comes back late says nothing about a turn that started since. One that
        # came from the thread's queue runs under the same claim, so its reply is compared too.
        claim, reply = self._thread_stops.generation(place_id), self._threads.generation(place_id)
        try:
            with while_wanted(lambda: live() and self.owns() and not is_stopped()):
                if isinstance(place, discord.Thread):
                    await safe_thread_send(
                        place,
                        view=view,
                        reference=reference,
                        allowed_mentions=None if reference is None else _NO_PING,
                        before_retry=may_send_again,
                    )
                elif reference is None:
                    await place.send(view=view)
                else:
                    await place.send(view=view, reference=reference, allowed_mentions=_NO_PING)
        except NoLongerWanted:
            return "silent" if self.owns() and is_stopped() else "later"
        except (discord.DiscordException, OSError, TimeoutError) as error:
            if held_back:  # The error is the first send's, and the thread is open again.
                return refusal
            if isinstance(place, discord.Thread):
                same_reply = self._threads.generation(place_id) is reply
                if self._stop_on(place_id, error, claim, same_reply=same_reply):
                    return "silent"
            log.warning("discord.message.notice_failed", error_type=type(error).__name__)
            return refusal
        return "sent"

    def _stopped_thread(self, thread_id: int) -> bool:
        return self._thread_stops.get(thread_id) is not None

    def _stop_on(
        self, thread_id: int, error: BaseException, claim: int, *, same_reply: bool
    ) -> bool:
        """Remember that a failed notice found its thread gone or closed. False when nothing
        was learned about the thread as it is now."""
        if (stop := stop_reason_of(error, write="send")) is None:
            return False
        reason, code = stop
        if reason == "closed" and not same_reply:
            return False
        self._thread_stops.signal(
            thread_id, reason=reason, code=code, phase="notice", generation=claim
        )
        return self._stopped_thread(thread_id)

    async def say_not_handled(
        self, place: discord.Thread, message: discord.Message, *, live: Callable[[], bool]
    ) -> bool:
        """Tell the sender of a queued message whose turn never came."""
        return await self.say(
            place, message, notice_card(FAILED_NOTICE), reply=True, live=self._while(live)
        )

    def _while(self, live: Callable[[], bool]) -> Callable[[], bool]:
        return lambda: live() and self._may_end()

    # --- What the pass and the queue need ---

    def transaction(self) -> AbstractAsyncContextManager[AsyncSession]:
        return self._runtime.sessionmaker.begin()

    def in_scope(self) -> ColumnElement[bool]:
        """Rows of the servers this process serves, without those a replay may still answer.

        Always the same bind parameters, one array each: no tenant and no hold are empty ones.
        """
        c = DISCORD_ROWS.table.c
        tenants = list(self._served()) if self.owns() else []
        holds = list(self._holds)
        everything = any(hold.intents is None for hold in holds)
        intents = [intent for hold in holds for intent in hold.intents or ()]
        kept = or_(
            literal(everything),
            func.coalesce(c.turn_card_intent_id == any_(literal(intents, ARRAY(Uuid()))), False),
        )
        return and_(
            c.tenant_id == any_(literal(tenants, ARRAY(Uuid()))),
            or_(c.handled, c.owner_key == self.me, not_(kept)),
        )

    async def may_post(self, row: Owed) -> Permission:
        try:
            return await within(SAY_S, self._may_post_row(row))
        except Exception as error:
            log.warning("discord.message.permission_failed", error_type=type(error).__name__)
            return "unknown"

    async def _may_post_row(self, row: Owed) -> Permission:
        if not self.owns():
            return "unknown"
        tenant_id, message_id = row.key
        if self._stopped_thread(int(message_id)):
            return "no"
        place = await self._place(row)
        if place is None or isinstance(place, str):
            allowed: Permission = "no" if place is None else "unknown"
        else:
            allowed = await self._permission(tenant_id, place, str(message_id))
        # A No closes the message for good, so one that came too late is no answer.
        return allowed if self.owns() else "unknown"

    async def _may_post_about(self, message: discord.Message) -> Permission:
        """The queue's question, about the place a message was queued in."""
        if not self.owns():
            return "unknown"
        tenant_id, message_id = key_of(message)
        allowed = await self._permission(tenant_id, self._place_of(message), message_id)
        return allowed if self.owns() else "unknown"

    async def _place(self, row: Owed) -> discord.abc.Messageable | Literal["unknown"] | None:
        """The channel a row names; None when nothing can be posted there any more."""
        try:
            channel = await self._channel_of(int(row.extra["channel_id"]))
        except (discord.NotFound, discord.Forbidden):
            return None
        except (discord.DiscordException, OSError, TimeoutError):
            return "unknown"
        return channel if isinstance(channel, discord.abc.Messageable) else None

    async def tell(self, row: Owed, notice: Notice) -> bool:
        tenant_id, message_id = row.key
        guild = self._served().get(tenant_id)
        if guild is None or not self._may_end():
            return False

        async def work() -> _Delivery:
            place = await self._place(row)
            if place is None or isinstance(place, str):
                return "later"  # The next look at the rules settles it.
            return await self._deliver(
                row.key,
                place,
                notice_card(_TEXTS[notice]),
                reference=_reference(int(message_id), int(row.extra["channel_id"]), guild.id),
                live=self._may_end,
                no_is_final=False,
                permission=self._permission,
            )

        return await self._bounded(work()) == "sent"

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

    def hold_back_for_replay(
        self, intents: Iterable[UUID] | None = None, *, limit_s: float | None = HOLD_BACK_S
    ) -> HoldBack | None:
        """`hold_back`, when this process reads the channels for what a dead one left."""
        if not self.replays_history:
            return None
        kept = None if intents is None else frozenset(intents)
        if kept is not None and not kept:
            return None
        return self.hold_back(kept, limit_s=limit_s)

    def hold_back(
        self, intents: frozenset[UUID] | None = None, *, limit_s: float | None = HOLD_BACK_S
    ) -> HoldBack:
        """Keep other processes' waiting rows from the pass: a replay may answer them yet.

        With `intents` only the rows linked to those cards. Both could try; the row's lock
        lets one through, so this only decides which of the two the person gets.
        """
        return HoldBack(self._holds, intents, limit_s)

    def start_pass(self) -> None:
        """Run the pass from now on; a second call does nothing."""
        if self._loop_task is None and not self.stopping:
            self._loop_task = asyncio.create_task(self._run_pass(), name="discord.message_pass")

    async def _run_pass(self) -> None:
        while not self.stopping:
            await asyncio.sleep(PASS_INTERVAL_S)
            try:
                await self.message_pass.run_once()
            except Exception as error:
                log.warning("discord.message_pass_failed", error_type=type(error).__name__)

    def stop(self) -> None:
        """Take nothing new from this step on. Cancels no turn and is safe to repeat."""
        self.stopping = True
        self.message_pass.freeze()
        if self._loop_task is not None:
            self._loop_task.cancel()  # The rows of a round are tasks of their own.
        if self.queue is not None:
            self.queue.stop()

    def loops(self) -> set[asyncio.Task[None]]:
        """The pass's loop while it has not ended, for a stop to wait for beside its turns."""
        return set() if self._loop_task is None or self._loop_task.done() else {self._loop_task}

    async def close(self) -> None:
        """End what is left, after every turn and handler was joined; the clients still work.

        There is one close: every caller waits for it, and one that is cancelled does not stop
        it. Each part keeps its own time. No limit may be put around this: it would cut off the
        last try to record what was already told, and the person would be told twice.
        """
        self.stop()
        self.admitting, self.closing = False, True
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close())
        await asyncio.shield(self._close_task)

    async def _close(self) -> None:
        """Never raises: what calls this still has Discord and the database to close."""
        try:
            if self.queue is not None:
                await self.queue.close(within_s=CLOSE_QUEUE_S)
        except Exception as error:
            log.warning("discord.message_queue_close_failed", error_type=type(error).__name__)
        try:
            await self._close_pass()
        except Exception as error:
            log.warning("discord.message_pass_close_failed", error_type=type(error).__name__)

    async def _close_pass(self) -> None:
        now = asyncio.get_running_loop().time
        until = now() + CLOSE_PASS_S
        try:
            left = await self.message_pass.close(within_s=CLOSE_PASS_S)
        except CloseAborted as aborted:
            left = aborted.left
        if loops := self.loops():  # cancelled at the stop; a drain joined it before
            await asyncio.wait(loops, timeout=max(0.0, until - now()))
        if left.unrecorded or left.rows:
            log.warning(
                "discord.message_pass_abandoned", unrecorded=left.unrecorded, rows=left.rows
            )


_NO_PING = discord.AllowedMentions(everyone=False, users=False, roles=False, replied_user=False)


def _reference(message_id: int, channel_id: int, guild_id: int) -> discord.MessageReference:
    """Discord sends a plain message when there is none with this id, as for a button press."""
    return discord.MessageReference(
        message_id=message_id, channel_id=channel_id, guild_id=guild_id, fail_if_not_exists=False
    )
