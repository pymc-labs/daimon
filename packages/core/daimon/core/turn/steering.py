"""Steer a message that arrives while a reply runs into that reply.

A chat path that holds such a message offers it here, right after queueing it and with no
await between, so a reply that already ended refuses it. The reply takes it only when it
runs for the same person in the same conversation and its backend accepts it (only a
self-hosted reply opens for this). It is taken only once the backend delivered it. When
the reply ends, `settle` asks again for each offer still waiting; if one still waits, it
ends the backend's turn first, which nobody reads any more, then asks until the answer
is final; one still undecided at settling's bound is asked about again before the next reply
(`took`). One not taken starts the next reply, as before. A message is therefore answered
once: by the running reply, or by the next.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from contextvars import ContextVar

import structlog
from daimon.core.stores.pending_skill_adds import is_affirmative
from mux.errors import ProviderError, UnsupportedCapability

log = structlog.get_logger(__name__)

type Steer = Callable[[str, str], Awaitable[str]]
"""Post (text, key) into the running reply; the receipt's status, the same for a retry."""

type End = Callable[[], Awaitable[None]]
"""End the reply's turn at the backend, unless it ended or its own stop asked already."""

SETTLE_S = 10.0
_ASKS = 20
_ASK_GAP_S = 0.25
_REFUSED = frozenset({"turn_not_running", "expected_turn_mismatch", "empty_input"})
_TAKEN_BOUND = 10_000
_taken: dict[str, None] = {}
_unsettled: dict[str, tuple[Reply, str]] = {}

current: ContextVar[Reply | None] = ContextVar("steering_reply", default=None)


class Reply:
    """One reply's steering: whom it answers, how to reach it and what it was offered."""

    def __init__(self) -> None:
        self.person: str | None = None
        self.session: str | None = None
        self._steer: Steer | None = None
        self._end: End | None = None
        self._closed = False
        self._ended = False
        self._offers: dict[str, tuple[str, asyncio.Task[str | None]]] = {}

    def open(self, session: str, steer: Steer, end: End) -> None:
        """The backend can take steered messages from now on; only the session of the turn
        that bound this reply opens it, never a helper's turn running inside it."""
        if self._steer is None and not self._closed and session == self.session:
            self._steer, self._end = steer, end

    def offer(self, person: str, text: str, key: str) -> asyncio.Task[str | None] | None:
        if (
            self._closed
            or self._steer is None
            or person != self.person
            or not text.strip()
            or is_affirmative(text)  # answers an approval question; never folded in
            or key in self._offers
        ):
            return None
        task = asyncio.get_running_loop().create_task(_status(self._steer, text, key))
        self._offers[key] = text, task
        return task

    async def settle(self) -> None:
        """Close, then record each offer the backend delivered; one still waiting ends the
        turn, so its answer becomes final. One undecided at the bound waits for `took`."""
        self._closed = True
        offers = list(self._offers.items())
        for key, (text, _) in offers:
            _hold(_unsettled, key, (self, text))
        firsts = await asyncio.gather(*(task for _, (_, task) in offers), return_exceptions=True)
        for (key, (text, _)), first in zip(offers, firsts, strict=True):
            await self.decide(key, text, first if isinstance(first, str | None) else "unknown")

    async def decide(self, key: str, text: str, state: str | None) -> None:
        """Ask until the offer's answer is final; a resend of the same key is safe."""
        for _ in range(_ASKS):
            if state not in ("queued", "unknown") or self._steer is None:
                break
            if not self._ended and self._end is not None:
                self._ended = True
                with contextlib.suppress(Exception):
                    await self._end()
            else:
                await asyncio.sleep(_ASK_GAP_S)
            state = await _status(self._steer, text, key)
        if state in ("queued", "unknown"):
            return
        _unsettled.pop(key, None)
        if state == "processed":
            _hold(_taken, key, None)


def _hold[V](held: dict[str, V], key: str, value: V) -> None:
    held[key] = value
    while len(held) > _TAKEN_BOUND:
        del held[next(iter(held))]


async def _status(steer: Steer, text: str, key: str) -> str | None:
    """The offer's state; None when it was surely refused, "unknown" when it may have landed."""
    try:
        return await steer(text, key)
    except UnsupportedCapability:
        return None
    except ProviderError as error:
        return None if error.native_code in _REFUSED else "unknown"
    except Exception:
        log.warning("steering.offer_failed", exc_info=True)
        return "unknown"


def begin() -> Reply:
    """A reply starts in this context; the turn it runs binds it (`bind`)."""
    reply = Reply()
    current.set(reply)
    return reply


def bind(person: str, session: str) -> Reply | None:
    """The person a reply runs for, and its session; the reply, when this turn is the first
    to bind it."""
    reply = current.get()
    if reply is None or reply.person is not None:
        return None
    reply.person, reply.session = person, session
    return reply


async def offer(reply: Reply | None, person: str, text: str, key: str) -> bool:
    """Whether the running reply took or holds the message (keyed `key`) for now."""
    task = reply.offer(person, text, key) if reply is not None else None
    return task is not None and await asyncio.shield(task) in ("queued", "processed")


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
    if (held := _unsettled.pop(key, None)) is not None:
        reply, text = held
        with contextlib.suppress(Exception):
            await asyncio.wait_for(reply.decide(key, text, "unknown"), SETTLE_S)
        _unsettled.pop(key, None)
    return _taken.pop(key, False) is None
