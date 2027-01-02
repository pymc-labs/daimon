"""Processes as the message record sees them, for tests of who may claim and recover.

A reader's claim needs none of this. A writer's is fenced, so a test that claims as one
registers it here first.
"""

from __future__ import annotations

from secrets import randbits
from typing import Literal

from daimon.core.stores.worker_ownership import OWNER_LOSS_GRACE_S
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


def new_owner_key() -> int:
    """A key no other test uses: advisory locks are shared by the whole database."""
    return (1 << 62) + randbits(60)


async def register_process(
    session: AsyncSession,
    *,
    platform: str,
    mode: Literal["reader", "writer"],
    owner_key: int | None = None,
    silent_for_s: float | None = 0.0,
) -> int:
    """Register a process that beat `silent_for_s` ago; None is one that stopped cleanly."""
    key = new_owner_key() if owner_key is None else owner_key
    await session.execute(
        text("""
        INSERT INTO message_workers (owner_key, platform, mode, last_seen_at)
        VALUES (:key, :platform, :mode,
                clock_timestamp() - make_interval(secs => CAST(:silent AS double precision)))
        ON CONFLICT (owner_key) DO UPDATE SET last_seen_at = excluded.last_seen_at
        """),
        {"key": key, "platform": platform, "mode": mode, "silent": silent_for_s},
    )
    return key


#: Longer silent than anybody waits for a process.
LONG_DEAD_S = OWNER_LOSS_GRACE_S + 1.0
