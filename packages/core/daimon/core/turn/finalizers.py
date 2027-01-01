"""Ending a prepared turn: revoking its credential and freeing its provider key's place.

A turn that ran ends here, and so does one refused after its provider prepared it.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import structlog

log = structlog.get_logger(__name__)

#: How long a turn waits for its finalizer before returning; a slower one keeps running.
FINALIZE_TIMEOUT_S = 15.0

#: Finalizers still running past their wait: strong references so they are
#: never garbage collected mid-revocation; each removes itself when done.
PENDING_FINALIZERS: set[asyncio.Future[None]] = set()


def finalizer_done(task: asyncio.Future[None]) -> None:
    PENDING_FINALIZERS.discard(task)
    if task.cancelled():
        log.warning("turn.finalize_cancelled")
        return
    error = task.exception()
    if error is not None:
        log.warning("turn.finalize_failed", error=type(error).__name__)


async def finalize(finalizer: Callable[[], Awaitable[None]] | None) -> None:
    """Run a prepared turn's finalizer. Credential revocation must survive a second cancel
    of this task: the shielded call keeps running even if this wait is cancelled."""
    if finalizer is None:
        return
    pending = asyncio.ensure_future(finalizer())
    PENDING_FINALIZERS.add(pending)
    pending.add_done_callback(finalizer_done)
    try:
        await asyncio.wait_for(asyncio.shield(pending), timeout=FINALIZE_TIMEOUT_S)
    except TimeoutError:
        log.warning("turn.finalize_timeout", timeout_s=FINALIZE_TIMEOUT_S)
