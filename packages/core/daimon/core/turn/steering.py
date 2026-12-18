"""Steer a message that arrives while a reply runs into that reply.

A chat path that holds such a message offers it here, right after queueing it and with no
await between, so a reply that already ended refuses it. The reply takes it only when it
runs for the same person in the same conversation and its backend accepts it (only a
self-hosted reply opens for this). Once the reply ends, `settle` asks the backend again
whether each offer was taken; one that was not starts the next reply, as before. A
message is therefore answered once: by the running reply, or by the next.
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

SETTLE_S = 10.0
_REFUSED = frozenset({"turn_not_running", "expected_turn_mismatch", "empty_input"})
_TAKEN_BOUND = 10_000
_taken: dict[str, None] = {}

current: ContextVar[Reply | None] = ContextVar("steering_reply", default=None)


class Reply:
    """One reply's steering: whom it answers, how to reach it and what it was offered."""

    def __init__(self) -> None:
        self.person: str | None = None
        self.parked = False
        self._steer: Steer | None = None
        self._closed = False
        self._offers: dict[str, tuple[str, asyncio.Task[str | None]]] = {}

    def open(self, steer: Steer) -> None:
        """The backend can take steered messages for this reply from now on."""
        if self._steer is None and not self._closed:
            self._steer = steer

    def park(self) -> None:
        """The reply asked for an approval: it takes nothing further, and keeps what it holds
        for when it continues."""
        self.parked = True

    def offer(self, person: str, text: str, key: str) -> asyncio.Task[str | None] | None:
        if (
            self._closed
            or self.parked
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
        """Close, then record each offer the reply took; ask again for any still open."""
        self._closed = True
        offers = list(self._offers.items())
        firsts = await asyncio.gather(
            *(task for _, task in self._offers.values()), return_exceptions=True
        )
        for (key, (text, _)), first in zip(offers, firsts, strict=True):
            state = first if isinstance(first, str) or first is None else "unknown"
            if state in ("queued", "unknown") and self._steer is not None:
                state = await _status(self._steer, text, key)
            # A parked reply holds a queued message for when it continues.
            if state == "processed" or (state == "queued" and self.parked):
                _taken[key] = None
                while len(_taken) > _TAKEN_BOUND:
                    del _taken[next(iter(_taken))]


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


def bind(person: str) -> Reply | None:
    """The person a reply runs for; the reply, when this turn is the first to bind it."""
    reply = current.get()
    if reply is None or reply.person is not None:
        return None
    reply.person = person
    return reply


async def offer(reply: Reply | None, person: str, text: str, key: str) -> bool:
    """Whether the running reply took or holds the message (keyed `key`) for now."""
    task = reply.offer(person, text, key) if reply is not None else None
    return task is not None and await asyncio.shield(task) in ("queued", "processed")


async def settle(reply: Reply | None) -> None:
    """Settle a turn's reply, bounded; a reply whose answer is unknown took nothing."""
    if reply is None:
        return
    with contextlib.suppress(Exception):
        await asyncio.wait_for(asyncio.shield(reply.settle()), SETTLE_S)


def took(key: str) -> bool:
    """Whether a reply took the message keyed `key`; it is then answered."""
    return _taken.pop(key, False) is None
