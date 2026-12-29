"""When a private chat says again who is answering it."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta

QUIET_FOR = timedelta(hours=4)
"""How long the person was away before their message."""

SHOW_AGAIN_AFTER = timedelta(hours=24)
SHOW_AGAIN_MESSAGES = 20
"""How old the last showing is by then, in time or in messages of theirs."""


def reminder_due(previous: Sequence[datetime], *, shown_at: datetime | None, now: datetime) -> bool:
    """Whether the message sent at `now` gets a reminder above its reply.

    `previous` are the times of the person's earlier messages here. With none, the last
    showing stands in for them. `shown_at` None means never shown.
    """
    before = max(previous, default=shown_at)
    if before is None or now - before < QUIET_FOR:
        return False
    return (
        shown_at is None
        or now - shown_at >= SHOW_AGAIN_AFTER
        or sum(sent > shown_at for sent in previous) >= SHOW_AGAIN_MESSAGES
    )
