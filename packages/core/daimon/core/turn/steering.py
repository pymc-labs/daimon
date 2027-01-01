"""Steer a message that arrives while a reply runs into that reply.

A chat path that holds such a message offers it here, right after queueing it and with no
await between, so a reply that already ended refuses it. The reply takes it only when it
runs for the same person in the same conversation and its backend accepts it (only a
self-hosted reply opens for this). It is taken only once the backend delivered it. When
the reply ends, `settle` asks again for each offer still waiting; if one still waits, it
ends the backend's turn first, which nobody reads any more, then asks until the answer
is final; one still undecided at settling's bound is asked about again before the next reply
(`took`). One not taken starts the next reply, as before. A message is therefore answered
once: by the running reply, or by the next. A message with files is offered with a loader
(`Load`), read once per offer and built as a new reply's input is (`turn_media`).
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
from collections.abc import Awaitable, Callable, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Literal

import structlog
from anthropic.types.beta.sessions import BetaManagedAgentsImageBlockParam
from daimon.core.media.files import WorkspaceFile
from daimon.core.media.video import MediaBlockParam, VideoAttachment, turn_media
from daimon.core.stores.pending_skill_adds import is_affirmative
from mux.errors import ProviderError, UnsupportedCapability

log = structlog.get_logger(__name__)

type Steer = Callable[[str, str, Sequence[MediaBlockParam]], Awaitable[str]]
"""Post (text, key, media) into the running reply; the receipt's status, the same for a retry."""


@dataclass(frozen=True)
class Attached:
    """A message with files as a new reply takes it: its text with a line per file, and the
    images, clips and files that ride with it."""

    text: str
    images: Sequence[BetaManagedAgentsImageBlockParam] = ()
    videos: Sequence[VideoAttachment] = ()
    files: Sequence[WorkspaceFile] = ()


type Load = Callable[[], Awaitable[Attached]]
"""Read a message's files; run once per offer."""

type End = Callable[[], Awaitable[None]]
"""End the reply's turn at the backend, unless it ended or its own stop asked already."""

type Status = Literal["taken", "not_taken", "undecided"]
"""What one reply knows about a message it was offered (`Reply.resolve`)."""

type Reserve = Callable[[str], Awaitable[bool]]
"""Record, before an offer is sent, that the message keyed so may reach the reply; False
refuses the offer."""

type OnTaken = Callable[[str], Awaitable[None]]
"""Record that the reply's backend took the message keyed so."""

type MaySend = Callable[[], bool]
"""Whether its caller may still hand the message over; asked right before each attempt."""

SETTLE_S = 10.0
_ASKS = 20
_ASK_GAP_S = 0.25
# Codes of a steer surely not queued; a refused file is refused with the same words by the
# next reply, which takes the message.
_REFUSED = frozenset(
    {"turn_not_running", "expected_turn_mismatch", "empty_input", "workspace_setup_failed"}
)
_TAKEN_BOUND = 10_000
_taken: dict[str, None] = {}
_unsettled: dict[str, Reply] = {}

current: ContextVar[Reply | None] = ContextVar("steering_reply", default=None)


class NotSent(Exception):
    """This call handed nothing to the backend: the offer's caller no longer may. Raised here
    and by a `Steer`, never read from a backend's answer."""


class Reply:
    """One reply's steering: whom it answers, how to reach it and what it was offered."""

    def __init__(self) -> None:
        self.person: str | None = None
        self.session: str | None = None
        self.profile: str | None = None
        self.model_input: frozenset[str] | None = None
        self._steer: Steer | None = None
        self._end: End | None = None
        self._closed = False
        self._ended = False
        self._ending = asyncio.Lock()
        self._offers: dict[str, asyncio.Task[str | None]] = {}
        self._posts: dict[str, tuple[str, list[MediaBlockParam]]] = {}
        self._may_send: dict[str, MaySend] = {}
        self._received: set[str] = set()
        # Offers the backend showed delivered, whatever failed here afterwards.
        self._delivered: set[str] = set()
        # Offers that an attempt was made for: the only ones the backend can have.
        self._tried: set[str] = set()
        # Offers whose keeper settled them without this reply's answer.
        self._revoked: set[str] = set()
        self.reserve: Reserve | None = None
        self.on_taken: OnTaken | None = None
        # Its caller records each offer's outcome itself and reads it with `resolve`:
        # nothing of this reply is kept for `took`.
        self.keeps_record = False
        self._settled = False
        self._settling: asyncio.Task[None] | None = None
        # Questions that outlived the bound of whoever asked.
        self._given_up: list[asyncio.Task[Any]] = []
        self._confirmed: set[str] = set()
        self._refused: set[str] = set()
        self._resolving: dict[str, asyncio.Task[None]] = {}
        # Whether the backend reports each delivered input as an event of this turn.
        self.reports_inputs = False
        self._turn_over: Callable[[], bool] = lambda: False
        self._cut = False

    @property
    def closed(self) -> bool:
        """Whether it takes no new offer."""
        return self._closed

    @property
    def settled(self) -> bool:
        return self._settled

    def shut(self) -> None:
        """Take no new offer, although the turn may go on: an offer that is still reserving
        or reading its files is then not posted."""
        self._closed = True

    def cut(self) -> list[asyncio.Task[Any]]:
        """Ask the backend nothing from now on, for a process that is about to close its
        clients. Returns the posts and questions still under way, which the caller cancels
        and waits for."""
        self._closed = self._cut = True
        return [*(post for post in self._offers.values() if not post.done()), *self._questions()]

    def _questions(self) -> list[asyncio.Task[Any]]:
        settling = () if self._settling is None else (self._settling,)
        return [task for task in (*settling, *self._resolving.values()) if not task.done()]

    def give_up(self) -> None:
        """Note that the questions under way outlived the bound of whoever asked."""
        self._given_up = self._questions()

    @property
    def stuck(self) -> bool:
        """Whether a question somebody gave up still has not ended. What it learns counts."""
        return any(not question.done() for question in self._given_up)

    def open(
        self,
        session: str,
        steer: Steer,
        end: End,
        *,
        reports_inputs: bool = False,
        turn_over: Callable[[], bool] = lambda: False,
    ) -> None:
        """The backend can take steered messages from now on; only the session of the turn
        that bound this reply opens it, never a helper's turn running inside it. `turn_over`:
        the backend proved that this turn ended, so it takes no message it has not seen."""
        if self._steer is None and not self._closed and session == self.session:
            self.reports_inputs, self._turn_over = reports_inputs, turn_over
            # Offers and settling come from other tasks' contexts; both calls run in the turn's.
            turn = contextvars.copy_context()

            async def run_in_turn[T](work: Callable[[], Awaitable[T]]) -> T:
                async def call() -> T:
                    return await work()

                return await asyncio.create_task(call(), context=turn.copy())

            async def in_turn(text: str, key: str, media: Sequence[MediaBlockParam]) -> str:
                async def attempt() -> str:
                    if not self.may_attempt(key):
                        raise NotSent
                    first = key not in self._tried
                    self._tried.add(key)
                    try:
                        status = await steer(text, key, media)
                    except NotSent:  # refused on its way, before it reached the backend
                        if first:
                            self._tried.discard(key)
                        raise
                    if status in ("queued", "processed"):
                        self.received(key, delivered=status == "processed")
                    return status

                return await run_in_turn(attempt)

            async def end_in_turn() -> None:
                await run_in_turn(end)

            self._steer, self._end = in_turn, end_in_turn

    def may_attempt(self, key: str) -> bool:
        """Asked right before each attempt that can deliver an offer, a transport's own retry
        included. What the backend has already is only asked about, which delivers nothing.

        Asking is posting again, and a turn that runs takes a message it has not seen. So
        once a reply that keeps its record is closed, an offer with a `may_send` that is not
        known to be received is posted again only when the turn is proved over."""
        if self._cut:
            return False
        if key in self._received or key in self._confirmed:
            return True
        may_send = self._may_send.get(key)
        if key in self._revoked or (may_send is not None and not may_send()):
            return False
        if not (self.keeps_record and self._closed):
            return True
        return key in self._tried and (may_send is None or self._turn_over())

    @property
    def needs_proof(self) -> bool:
        """Whether its turn counts as over only once the backend proved it (`may_attempt`)."""
        return self.keeps_record and bool(self._may_send)

    def revoke(self, key: str) -> None:
        """Whoever keeps this offer settled it without an answer: nothing may deliver it now,
        nor may a question that is under way."""
        self._revoked.add(key)

    def received(self, key: str, *, delivered: bool = False) -> None:
        """The backend showed, by an answer or an event, that it has this offer. Told before
        anything else is awaited: a local write that fails next must not hide it."""
        if key in self._may_send:  # nobody else's offers are ever held back
            self._received.add(key)
            if delivered:
                self._delivered.add(key)

    def offer(
        self,
        person: str,
        text: str,
        key: str,
        load: Load | None = None,
        may_send: MaySend | None = None,
    ) -> asyncio.Task[str | None] | None:
        if (
            self._closed
            or self._steer is None
            or person != self.person
            or not (text.strip() or load)
            or is_affirmative(text)  # answers an approval question; never folded in
            or key in self._offers
            or (load is not None and self.profile is None)
            or (may_send is not None and not may_send())
        ):
            return None
        if may_send is not None:
            self._may_send[key] = may_send
        task = asyncio.get_running_loop().create_task(self._post(self._steer, text, key, load))
        self._offers[key] = task
        return task

    async def _post(self, steer: Steer, text: str, key: str, load: Load | None) -> str | None:
        """Read the message's files once; every resend posts the same input."""
        if self.reserve is not None:
            try:
                reserved = await self.reserve(key)
            except Exception:
                log.warning("steering.reserve_failed", exc_info=True)
                reserved = False
            if not reserved or self._closed:  # refused, or the reply ended meanwhile
                return None
        media: list[MediaBlockParam] = []
        if load is not None and self.profile is not None:
            try:
                attached = await load()
                text, media = await turn_media(
                    self.profile,
                    attached.text,
                    attached.images,
                    attached.videos,
                    attached.files,
                    self.model_input,
                )
            except Exception:
                log.warning("steering.load_failed", exc_info=True)
                return None
            if self._closed:  # the reply ended while its files were read
                return None
        self._posts[key] = text, media
        try:
            return await _status(steer, key, text, media)
        except NotSent:
            return None

    async def settle(self) -> None:
        """Close, then record each offer the backend delivered; one still waiting ends the
        turn, so its answer becomes final. One undecided at the bound waits for `took`."""
        self._closed = True
        try:
            offers = list(self._offers.items())
            if not self.keeps_record:
                for key, _ in offers:
                    _hold(_unsettled, key, self)
            firsts = await asyncio.gather(*(task for _, task in offers), return_exceptions=True)
            for (key, _), first in zip(offers, firsts, strict=True):
                await self.decide(key, first if isinstance(first, str | None) else "unknown")
        finally:
            self._settled = True

    async def settle_within(self, seconds: float) -> None:
        """Settle in a task of this reply, and wait for that at most `seconds`. Then, or when
        the caller is cancelled, it is cancelled and not waited for: a call in it can ignore
        that. Until it ends, whoever settles this reply again waits for the same task."""
        self._closed = True  # In this step: an offer that has not posted yet must not any more.
        settling = self._settling
        if settling is None or settling.done():
            settling = self._settling = asyncio.get_running_loop().create_task(self.settle())
            settling.add_done_callback(lambda task: task.cancelled() or task.exception())
        try:
            await asyncio.wait({settling}, timeout=seconds)
        finally:
            if not settling.cancelling():  # A second cancel would only break its clean-up off.
                settling.cancel()

    async def settling_ended(self) -> None:
        """Wait for a settling that was given up (`settle_within`), and do not cancel it."""
        if self._settling is not None and not self._settling.done():
            await asyncio.wait({self._settling})

    async def decide(self, key: str, state: str | None) -> None:
        """Ask until the offer's answer is final; a resend of the same key is safe."""
        state = await self._ask(key, state)
        if state in ("queued", "unknown"):
            return
        if not self.keeps_record:
            _unsettled.pop(key, None)
        if state == "processed":
            if not self.keeps_record:
                _hold(_taken, key, None)
            await self.confirm(key)
        elif state is None:
            self._refused.add(key)

    async def _ask(self, key: str, state: str | None) -> str | None:
        def recorded() -> bool:
            # A delivery this reply's own events already showed needs no further ask.
            return self.keeps_record and (key in self._confirmed or key in self._delivered)

        asked_to_end = False
        for _ in range(_ASKS):
            if (
                state not in ("queued", "unknown")
                or self._steer is None
                or (post := self._posts.get(key)) is None
                or recorded()
                or self._cut
            ):
                break
            if not (self._ended or asked_to_end) and self._end is not None:
                # An end that failed proves nothing: where proof is needed, the next question
                # asks for it again. It delivers nothing.
                asked_to_end = True
                async with self._ending:  # Whoever else asks waits for this end.
                    if mine := not self._ended:
                        self._ended = not self.needs_proof
                        try:
                            await self._end()
                        except Exception:
                            log.warning("steering.end_failed", exc_info=True)
                        self._ended = self._ended or self._turn_over()
                if not mine and self.may_attempt(key):
                    await asyncio.sleep(_ASK_GAP_S)
            elif self.may_attempt(key):
                await asyncio.sleep(_ASK_GAP_S)
            if recorded():
                break
            try:
                state = await _status(self._steer, key, *post)
            except NotSent:
                break  # what an earlier attempt did stays as it was known
        # Shown, but not confirmed yet: what failed here after it must not hide it.
        return "processed" if self.keeps_record and key in self._delivered else state

    async def confirm(self, key: str) -> None:
        """The backend took this offer: tell whoever records it (`on_taken`), once. The call
        is one attempt at that record, not proof of it."""
        if key not in self._offers or key in self._confirmed:
            return
        self._confirmed.add(key)
        if self.on_taken is not None:
            try:
                await self.on_taken(key)
            except Exception:
                log.warning("steering.on_taken_failed", exc_info=True)

    async def resolve(self, key: str) -> Status:
        """What this reply knows of an offer, for a caller that keeps its own record. Reads:
        it consumes nothing, and until the reply has settled it asks nothing and ends
        nothing. After that it asks the backend about an offer settling left undecided,
        within settling's bound; callers share one ask, and a cancelled caller does not
        cancel it."""
        if (known := self.known(key)) is not None:
            return known
        if not self._settled:
            return "undecided"
        task = self._resolving.get(key)
        if task is None:
            task = asyncio.get_running_loop().create_task(self._resolve(key))
            self._resolving[key] = task
            task.add_done_callback(lambda _: self._resolving.pop(key, None))
        await asyncio.shield(task)
        return self.known(key) or "undecided"

    def was_received(self, key: str) -> bool:
        """Whether the backend showed that it has this offer, taken or still waiting."""
        return key in self._received

    def was_posted(self, key: str) -> bool:
        """Whether the backend may have been sent this offer, whatever came of it."""
        return key in self._tried

    def known(self, key: str) -> Status | None:
        """What is already certain about an offer; None while it is not. Asks nobody."""
        if key not in self._offers:
            return "not_taken"
        # A delivery outranks a later refusal, and a failure to note it here.
        if key in self._confirmed or (self.keeps_record and key in self._delivered):
            return "taken"
        if key in self._refused:
            return "not_taken"
        return None

    async def _resolve(self, key: str) -> None:
        offer = self._offers[key]
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(SETTLE_S):
                await asyncio.wait({offer})
                if key not in self._tried:  # it ended before anything was posted
                    self._refused.add(key)
                    return
                failed = offer.cancelled() or offer.exception() is not None
                state = None if failed else offer.result()
                # Anything but a delivery or a sure refusal is asked about again.
                final = not failed and state in (None, "processed")
                state = await self._ask(key, state if final else "unknown")
                if state == "processed":
                    await self.confirm(key)
                elif state is None:
                    self._refused.add(key)


def _hold[V](held: dict[str, V], key: str, value: V) -> None:
    held[key] = value
    while len(held) > _TAKEN_BOUND:
        del held[next(iter(held))]


async def _status(
    steer: Steer, key: str, text: str, media: Sequence[MediaBlockParam]
) -> str | None:
    """The offer's state; None when it was surely refused, "unknown" when it may have landed.
    `NotSent` passes: what it means depends on the attempts before."""
    try:
        return await steer(text, key, media)
    except NotSent:
        raise
    except UnsupportedCapability:
        return None
    except ProviderError as error:
        refused = {error.native_code, error.native_error_code} & _REFUSED
        return None if refused else "unknown"
    except Exception:
        log.warning("steering.offer_failed", exc_info=True)
        return "unknown"


def begin() -> Reply:
    """A reply starts in this context; the turn it runs binds it (`bind`)."""
    reply = Reply()
    current.set(reply)
    return reply


def bind(
    person: str,
    session: str,
    *,
    profile: str | None = None,
    model_input: frozenset[str] | None = None,
) -> Reply | None:
    """The person a reply runs for, and its session; the reply, when this turn is the first
    to bind it. Its `profile` and model's inputs build a steered message's files; with none,
    a message with files waits for the next reply."""
    reply = current.get()
    if reply is None or reply.person is not None:
        return None
    reply.person, reply.session = person, session
    reply.profile, reply.model_input = profile, model_input
    return reply


async def offer(
    reply: Reply | None,
    person: str,
    text: str,
    key: str,
    load: Load | None = None,
    may_send: MaySend | None = None,
) -> bool:
    """Whether the running reply took or holds the message (keyed `key`) for now; `load`
    reads the files it carries, and a no from `may_send` ends its attempts."""
    task = reply.offer(person, text, key, load, may_send) if reply is not None else None
    if task is None:
        return False
    try:
        return await asyncio.shield(task) in ("queued", "processed")
    except asyncio.CancelledError:
        caller = asyncio.current_task()
        if not task.cancelled() or (caller is not None and caller.cancelling()):
            raise
        # Settling cut the offer short (its files still loading): the next reply takes it.
        return False


async def offer_for_answer(
    reply: Reply | None,
    *,
    current: Callable[[], bool],
    answer: Callable[[], Awaitable[str | None]],
    matches: Callable[[str | None], bool],
    person: str,
    text: str,
    key: str,
    load: Load | None = None,
    may_send: MaySend | None = None,
) -> bool:
    """Offer only to the reply captured before looking up the current answer.

    The lookup may let the queued message start its own next turn. The current
    check and task creation have no await between them, so that turn cannot
    receive the same message as both initial and steered input.
    """
    if reply is None:
        return False
    name = await answer()
    if not current() or not matches(name):
        return False
    return await offer(reply, person, text, key, load, may_send)


async def settle(reply: Reply | None) -> None:
    """Settle a turn's reply, bounded; `took` decides an offer it left undecided. Where the
    reply keeps its record, a call that ignores its cancel does not hold the turn either."""
    if reply is None:
        return
    if reply.keeps_record:
        await reply.settle_within(SETTLE_S)
        return
    with contextlib.suppress(Exception):
        await asyncio.wait_for(reply.settle(), SETTLE_S)


async def took(key: str) -> bool:
    """Whether a reply took the message keyed `key`; it is then answered. One its reply left
    undecided is asked about again, its turn ended; still unknown, the backend could not be
    reached, and the next reply, which needs it too, answers it or fails."""
    if (reply := _unsettled.pop(key, None)) is not None:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(reply.decide(key, "unknown"), SETTLE_S)
        _unsettled.pop(key, None)
    return take_processed(key)


def take_processed(key: str) -> bool:
    """Consume an already confirmed receipt without another backend call."""
    return _taken.pop(key, False) is None
