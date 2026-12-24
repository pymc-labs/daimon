"""The fitting Space that bounds work gathered for a Discord room."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from daimon.core.call_place import CallPlace
from daimon.core.place_decision import Operation, Placed, Unplaced, decide_operation
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def room_space_binding(
    sessions: async_sessionmaker[AsyncSession],
    caller: CallPlace,
    *,
    clock: Callable[[], datetime],
) -> str | None:
    """The room's Space, or None when facts are unknown or Spaces is off."""
    decision = await decide_operation(
        sessions, caller, Operation("", "", "", listing=True), clock=clock
    )
    return decision.room_space if isinstance(decision, Placed | Unplaced) else None
