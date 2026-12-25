"""The fitting Space that bounds work gathered for a Discord room."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from daimon.core.call_place import CallPlace
from daimon.core.fire.subject import RoutineFacts
from daimon.core.place_decision import Operation, Placed, Unplaced, decide_operation
from daimon.core.rule_views import routine_destination_channel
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


async def routine_space_binding(
    sessions: async_sessionmaker[AsyncSession],
    row: RoutineFacts,
    *,
    platform: str,
    clock: Callable[[], datetime],
    parent_channel_id: str | None = None,
) -> str | None:
    """The Space of the room a routine posts into, for its run and for its delivery.

    A thread has its parent's Space. The parent is asked, so a thread that is archived or
    not listed is found too. `parent_channel_id` is the parent as Discord names it.
    """
    room = parent_channel_id or routine_destination_channel(row)
    if platform != "discord" or room is None:
        return None
    caller = CallPlace(
        row.tenant_id,
        "routine",
        platform,
        "channel",
        None,
        row.created_by_user_id,
        room,
        None,
        routine_id=row.id,
    )
    return await room_space_binding(sessions, caller, clock=clock)
