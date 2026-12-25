"""The audience rule for a bot post, pure: no I/O, no feature or store reads.

Kept apart from `daimon.core.audience_gate` so `authz` can use it without a cycle.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final, Literal

from daimon.core.turn_hold import TurnHold

if TYPE_CHECKING:
    from daimon.core.channel_audience import ChannelAudience

AUDIENCE_CONTAINED: Final = "audience_contained"
ROOM_ACCESS_CHANGED: Final = "room_access_changed"
AUDIENCE_STOPPED: Final = "Answer stopped: people outside the team can see this room now."
ROOM_ACCESS_STOPPED: Final = (
    "Answer stopped: this room's data access changed while I was answering. Ask again to continue."
)
#: The room's facts stayed unknown past the output gate's wait for an answer's write:
#: refused like a contained room, but nobody knows outsiders can read it.
AUDIENCE_UNCONFIRMED: Final = "audience_unconfirmed"
AudienceRefusal = Literal["audience_contained"]


def room_stop_words(reason: str | None) -> str | None:
    """The same stop notice for every delivery path, without naming the room or Space."""
    if reason is None:
        return None
    return {
        AUDIENCE_CONTAINED: AUDIENCE_STOPPED,
        ROOM_ACCESS_CHANGED: ROOM_ACCESS_STOPPED,
    }.get(reason)


def audience_refusal(
    fact: ChannelAudience, hold: TurnHold | None, channel_id: str | None, parent_id: str | None
) -> AudienceRefusal | None:
    """`audience_contained` when the destination is contained and the execution is not held to it.

    A held answer in its own room, and in the threads under it, passes. `fact.contained`
    already counts an unknown room as contained.
    """
    if not fact.contained:
        return None
    if hold is not None and hold.contains(channel_id, parent_id):
        return None
    return AUDIENCE_CONTAINED


__all__ = [
    "AUDIENCE_CONTAINED",
    "AUDIENCE_UNCONFIRMED",
    "ROOM_ACCESS_CHANGED",
    "AUDIENCE_STOPPED",
    "ROOM_ACCESS_STOPPED",
    "AudienceRefusal",
    "audience_refusal",
    "room_stop_words",
]
