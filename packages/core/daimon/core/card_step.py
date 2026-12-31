"""A card is a notice, never a gate: the work that comes after it in the same flow still runs.

Where a person waits for something that follows a card (a queued turn, the answer the agent goes
on from, the page after a sign-in), the whole card step goes through `as_notice`: our own reading
and building as well as each platform call. `tests/parity/test_card_gates.py` lists the places.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import structlog

log = structlog.get_logger(__name__)


@dataclass(frozen=True)
class NotShown:
    """The card step failed, on the platform's side or ours, with `error`."""

    error: Exception


async def as_notice[T](step: Callable[[], Awaitable[T]], *, call: str) -> T | NotShown:
    """What `step` returned, or `NotShown` with the traceback logged. `call` names it there.

    A cancellation and a process exit pass."""
    try:
        return await step()
    except Exception as exc:  # named boundary: a card is a notice; the work after it still runs
        log.exception("card_step.not_shown", call=call, error_type=type(exc).__name__)
        return NotShown(exc)
