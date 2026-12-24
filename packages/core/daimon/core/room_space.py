"""The fitting Space that bounds work gathered for a Discord room."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from daimon.core.call_place import CallPlace
from daimon.core.place_decision import Off, Operation, Placed, decide_operation
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def room_space_binding(
    sessions: async_sessionmaker[AsyncSession],
    caller: CallPlace,
    *,
    clock: Callable[[], datetime],
) -> str | None:
    """None when Spaces is off, or a name (empty if no single Space fits)."""
    decision = await decide_operation(
        sessions, caller, Operation("", "", "", listing=True), clock=clock
    )
    if isinstance(decision, Off):
        return None
    if (
        isinstance(decision, Placed)
        and decision.classification == "space"
        and decision.fits
        and len(decision.spaces) == 1
    ):
        return decision.spaces[0].name
    return ""
