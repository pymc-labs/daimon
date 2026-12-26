"""Where a person is asked about a connection, in their words: who can read the answers, the
Space of the room, and the conversation their press is a yes for."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Final

from daimon.core.call_place import CallPlace
from daimon.core.confirmation import card_words
from daimon.core.connections.access import Sessions
from daimon.core.connections.agent_use import TRY_AGAIN, AgentTurn, Room, room_at
from daimon.core.connections.model import Refused
from daimon.core.connections.people import SPACE_MEMBERS
from daimon.core.stores.platform_names import get_channel_row
from daimon.core.stores.spaces import space_ids

ASK_IN_PRIVATE: Final = "Ask me in a private chat to connect it."
_NAME_WIDTH: Final = 80


@dataclass(frozen=True, slots=True)
class Here:
    """`readers` is the line that says who can read the answers, None in a private chat.
    `space` is the room's one Space, where its people can be shared with. `conversation` is
    what a press is also a yes for: empty where the person's own message did not begin the turn.
    `stands`: it is one for all their private chats with the agent, until they stop it."""

    conversation: str | None = None
    readers: str | None = None
    space: tuple[uuid.UUID, str] | None = None
    stands: bool = False


async def here(sessions: Sessions, turn: AgentTurn, *, now: datetime) -> Here | Refused:
    """Where the turn asks, read now. No card about a connection goes where people from outside
    read, or where nobody can say who does."""
    room = await room_at(sessions, turn.place, now, page=turn.page)
    if room.kind == "outsiders":
        return Refused(ASK_IN_PRIVATE)
    if room.kind == "unreadable":
        return Refused(TRY_AGAIN)
    space = None
    if room.space_id is not None and turn.place.platform in SPACE_MEMBERS:
        async with sessions() as session:
            named = (await space_ids(session, tenant_id=turn.place.tenant_id)).named
        space = next(((id_, name) for name, id_ in named.items() if id_ == room.space_id), None)
    return Here(
        turn.conversation if turn.own else None,
        await readers(sessions, turn.place, room),
        space,
        stands=turn.own and room.kind == "private",
    )


async def readers(sessions: Sessions, place: CallPlace, room: Room) -> str | None:
    """Who can read the answers here, as a card says it; None for the person alone."""
    if room.kind == "private":
        return None
    row = None
    if place.room_id is not None:
        async with sessions() as session:
            row = await get_channel_row(
                session,
                tenant_id=place.tenant_id,
                platform=place.platform,
                channel_id=place.room_id,
            )
    if row is None or row.status != "named":
        return "Others in this chat can read the answers."
    return f"People in #{card_words(row.name, limit=_NAME_WIDTH)} can read the answers."


__all__ = ["ASK_IN_PRIVATE", "Here", "here", "readers"]
