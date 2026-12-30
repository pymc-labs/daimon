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
_resolving: dict[str, asyncio.Task[None]] = {}

current: ContextVar[Reply | None] = ContextVar("steering_reply", default=None)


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
        self._offers: dict[str, asyncio.Task[str | None]] = {}
        self._posts: dict[str, tuple[str, list[MediaBlockParam]]] = {}
        self._confirmed: set[str] = set()
        self._confirmation_events: dict[str, asyncio.Event] = {}
        self.recorded: Callable[[str], Awaitable[bool]] | None = None
        self.persist_processed: Callable[[str, str], Awaitable[None]] | None = None
        self.on_open: Callable[[], asyncio.Task[str | None] | None] | None = None
        self._recovery: asyncio.Task[str | None] | None = None

    def confirm(self, key: str) -> None:
        """The running turn journaled the harness's proof that it took this input."""
        if key in self._offers:
            self._confirmed.add(key)
            self._confirmation_events[key].set()
            _unsettled.pop(key, None)
            _hold(_taken, key, None)

    def confirmed(self, key: str) -> bool:
        return key in self._confirmed

    def offered(self, key: str, state: str | None) -> bool:
        """One answer for every exit: the running reply's proof wins over the receipt."""
        return self.confirmed(key) or state in ("queued", "processed")

    def open(
        self,
        session: str,
        steer: Steer,
        end: End,
        *,
        recorded: Callable[[str], Awaitable[bool]] | None = None,
    ) -> None:
        """The backend can take steered messages from now on; only the session of the turn
        that bound this reply opens it, never a helper's turn running inside it."""
        if self._steer is None and not self._closed and session == self.session:
            # Offers and settling come from other tasks' contexts; both calls run in the turn's.
            turn = contextvars.copy_context()

            async def run_in_turn[T](work: Callable[[], Awaitable[T]]) -> T:
                async def call() -> T:
                    return await work()

                return await asyncio.create_task(call(), context=turn.copy())

            async def in_turn(text: str, key: str, media: Sequence[MediaBlockParam]) -> str:
                return await run_in_turn(lambda: steer(text, key, media))

            async def end_in_turn() -> None:
                await run_in_turn(end)

            self._steer, self._end = in_turn, end_in_turn
            self.recorded = recorded
            if self.on_open is not None:
                # Registration is synchronous: settle may begin before another
                # task gets a turn, and must already see this recovery offer.
                self._recovery = self.on_open()

    async def wait_recovery(self) -> None:
        """A reattached turn's saved offer is queried before its finish decision."""
        if self._recovery is not None:
            try:
                await asyncio.shield(self._recovery)
            except asyncio.CancelledError:
                caller = asyncio.current_task()
                if caller is not None and caller.cancelling():
                    raise
                if not self._recovery.cancelled():
                    raise
            except Exception:
                log.warning("steering.recovery_failed", exc_info=True)

    def offer(
        self, person: str, text: str, key: str, load: Load | None = None
    ) -> asyncio.Task[str | None] | None:
        if (
            self._closed
            or self._steer is None
            or person != self.person
            or not (text.strip() or load)
            or is_affirmative(text)  # answers an approval question; never folded in
            or key in self._offers
            or (load is not None and self.profile is None)
        ):
            return None
        task = asyncio.get_running_loop().create_task(self._post(self._steer, text, key, load))
        self._offers[key] = task
        self._confirmation_events[key] = asyncio.Event()
        return task

    async def _post(self, steer: Steer, text: str, key: str, load: Load | None) -> str | None:
        """Read the message's files once; every resend posts the same input."""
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
        state = await _status(steer, key, text, media)
        if state == "processed" and self.persist_processed is not None:
            await self.persist_processed(key, text)
        return state

    async def settle(self) -> None:
        """Close, then record each offer the backend delivered; one still waiting ends the
        turn, so its answer becomes final. One undecided at the bound waits for `took`."""
        self._closed = True
        offers = [(key, task) for key, task in self._offers.items() if not self.confirmed(key)]
        for key, _ in offers:
            _hold(_unsettled, key, self)
        try:
            await self.wait_recovery()
            await asyncio.gather(*(self._settle_offer(key, task) for key, task in offers))
        finally:
            if (caller := asyncio.current_task()) is not None and caller.cancelling():
                for key, task in offers:
                    if not self.confirmed(key) and not task.done():
                        task.cancel()

    async def _settle_offer(self, key: str, task: asyncio.Task[str | None]) -> None:
        confirmed = asyncio.create_task(self._confirmation_events[key].wait())
        decision: asyncio.Task[None] | None = None
        try:
            done, _ = await asyncio.wait((task, confirmed), return_when=asyncio.FIRST_COMPLETED)
            if confirmed in done:
                return
            try:
                first = task.result()
            except (Exception, asyncio.CancelledError):
                first = "unknown"
            decision = asyncio.create_task(self.decide(key, first))
            done, _ = await asyncio.wait((decision, confirmed), return_when=asyncio.FIRST_COMPLETED)
            if confirmed not in done:
                await decision
        except asyncio.CancelledError:
            if not self.confirmed(key) and not task.done():
                task.cancel()
            raise
        finally:
            confirmed.cancel()
            if decision is not None and not decision.done():
                decision.cancel()
            await asyncio.gather(
                confirmed, *((decision,) if decision is not None else ()), return_exceptions=True
            )

    async def decide(self, key: str, state: str | None) -> None:
        """Ask until the offer's answer is final; a resend of the same key is safe."""
        if key in self._confirmed:
            _unsettled.pop(key, None)
            return
        for _ in range(_ASKS):
            if (
                state not in ("queued", "unknown")
                or self._steer is None
                or (post := self._posts.get(key)) is None
            ):
                break
            if not self._ended and self._end is not None:
                self._ended = True
                try:
                    await self._end()
                except Exception:
                    log.warning("steering.end_failed", exc_info=True)
            else:
                await asyncio.sleep(_ASK_GAP_S)
            state = await _status(self._steer, key, *post)
        if state in ("queued", "unknown"):
            return
        if state == "processed":
            if self.persist_processed is not None and (post := self._posts.get(key)) is not None:
                await self.persist_processed(key, post[0])
            _hold(_taken, key, None)
        _unsettled.pop(key, None)


def _hold[V](held: dict[str, V], key: str, value: V) -> None:
    held[key] = value
    while len(held) > _TAKEN_BOUND:
        del held[next(iter(held))]


async def _status(
    steer: Steer, key: str, text: str, media: Sequence[MediaBlockParam]
) -> str | None:
    """The offer's state; None when it was surely refused, "unknown" when it may have landed."""
    try:
        return await steer(text, key, media)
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


def register_offer(
    reply: Reply, person: str, text: str, key: str
) -> asyncio.Task[str | None] | None:
    """Register a recovery offer synchronously before settlement can close the reply."""
    return reply.offer(person, text, key)


async def offer(
    reply: Reply | None, person: str, text: str, key: str, load: Load | None = None
) -> bool:
    """Whether the running reply took or holds the message (keyed `key`) for now; `load`
    reads the files it carries."""
    if reply is None:
        return False
    task = reply.offer(person, text, key, load)
    if task is None:
        return False
    try:
        return reply.offered(key, await asyncio.shield(task))
    except asyncio.CancelledError:
        caller = asyncio.current_task()
        if not task.cancelled() or (caller is not None and caller.cancelling()):
            raise
        # Settling cut the offer short (its files still loading): the next reply takes it.
        return reply.offered(key, None)


async def settle(reply: Reply | None) -> None:
    """Settle a turn's reply, bounded; `took` decides an offer it left undecided."""
    if reply is None:
        return
    with contextlib.suppress(Exception):
        await asyncio.wait_for(reply.settle(), SETTLE_S)


async def took(key: str) -> bool:
    """Whether a reply took the message keyed `key`; it is then answered. One its reply left
    undecided is asked about again, its turn ended; still unknown, the backend could not be
    reached, and the next reply, which needs it too, answers it or fails."""
    await resolve_unsettled(key)
    return take_processed(key)


async def resolve_unsettled(key: str) -> None:
    """Finish any harness lookup before a durable queue takes its row lock."""
    if (reply := _unsettled.get(key)) is None:
        return

    async def resolve() -> None:
        # With no definitive receipt or event at the bound, the next reply
        # takes the uncertain message rather than losing it.
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(reply.decide(key, "unknown"), SETTLE_S)
        if _unsettled.get(key) is reply:
            _unsettled.pop(key, None)

    task = _resolving.get(key)
    if task is None:
        task = asyncio.create_task(resolve())
        _resolving[key] = task

        def forget(finished: asyncio.Task[None]) -> None:
            if _resolving.get(key) is finished:
                _resolving.pop(key, None)

        task.add_done_callback(forget)
    await asyncio.shield(task)


def unsettled_keys(keys: Sequence[str]) -> tuple[str, ...]:
    """The locked queue's keys that still need harness I/O outside its row lock."""
    return tuple(key for key in keys if key in _unsettled)


async def partition_followups[T](
    messages: Sequence[T],
    key_of: Callable[[T], str | None],
    *,
    recorded: Callable[[str], Awaitable[bool]] | None = None,
    receipt_processed: Callable[[T], bool] | None = None,
    resolve_unsettled: bool = True,
) -> tuple[list[T], list[T]]:
    """Keep each follow-up's identity until the next reply actually starts.

    Return messages the running reply took and those the next reply must answer.
    Durable queues pass a journal lookup so a restarted process sees the same proof.
    Messages with no offer key are always kept.
    """
    taken: list[T] = []
    waiting: list[T] = []
    for message in messages:
        key = key_of(message)
        if key is not None and (
            (receipt_processed is not None and receipt_processed(message))
            or (await took(key) if resolve_unsettled else False)
            or (recorded is not None and await recorded(key))
        ):
            taken.append(message)
        else:
            waiting.append(message)
    return taken, waiting


def take_processed(key: str) -> bool:
    """Consume an already confirmed receipt without another backend call."""
    return _taken.pop(key, False) is None
