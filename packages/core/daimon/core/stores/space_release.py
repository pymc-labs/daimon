"""Which release each running process is, and the schema level its code needs.

The change that drops the agent key from Space-keyed tables must not run while a process
that still reads that key is serving, and a process that still reads it must not start
after the drop. Each process records itself (`record_boot`) and refreshes `seen_at` while it
runs; the drop raises `space_schema_floor` in the same transaction, so a process below the
floor refuses at boot instead of failing on a missing column mid-request.

Levels: `AGENT_KEY_LEVEL` is code that may still read access by agent; `SPACE_KEY_LEVEL` is
code that never names the agent key on the Space-keyed tables. Callers own the transaction.
"""

from __future__ import annotations

from datetime import datetime
from typing import Final

from daimon.core._models import SpaceReleaseSeen, SpaceSchemaFloor
from daimon.core.errors import DaimonError
from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

AGENT_KEY_LEVEL: Final = 1
SPACE_KEY_LEVEL: Final = 2


class ReleaseTooOld(DaimonError):
    """This build reads columns the database no longer has: it must not serve."""

    def __init__(self, *, release: str, level: int, floor: int) -> None:
        super().__init__(
            f"release {release} needs schema level {level}; this database is at {floor}."
            " Deploy a newer release."
        )
        self.release, self.level, self.floor = release, level, floor


async def record_boot(session: AsyncSession, *, process: str, release: str, level: int) -> None:
    """Record this process and its level, then check the floor, in the caller's one
    transaction. The insert waits while the drop holds its lock; once the drop commits, the
    floor read here sees it and refuses. A boot that commits first is seen by the drop."""
    values = {"release": release, "level": level, "booted_at": func.now(), "seen_at": func.now()}
    await session.execute(
        insert(SpaceReleaseSeen)
        .values(process=process, **values)
        .on_conflict_do_update(index_elements=[SpaceReleaseSeen.process], set_=values)
    )
    floor = await session.scalar(select(SpaceSchemaFloor.min_level))
    if floor is not None and level < floor:
        raise ReleaseTooOld(release=release, level=level, floor=floor)


async def heartbeat(session: AsyncSession, *, process: str) -> None:
    await session.execute(
        update(SpaceReleaseSeen)
        .where(SpaceReleaseSeen.process == process)
        .values(seen_at=func.now())
    )


async def stopped(session: AsyncSession, *, process: str) -> None:
    """A clean stop: the process no longer counts."""
    await session.execute(delete(SpaceReleaseSeen).where(SpaceReleaseSeen.process == process))


async def running_below(
    session: AsyncSession, *, level: int, seen_since: datetime
) -> list[tuple[str, str]]:
    """(process, release) of each process seen since `seen_since` whose code needs a level
    below `level`: what the drop waits for."""
    rows = await session.execute(
        select(SpaceReleaseSeen.process, SpaceReleaseSeen.release)
        .where(SpaceReleaseSeen.level < level, SpaceReleaseSeen.seen_at >= seen_since)
        .order_by(SpaceReleaseSeen.process)
    )
    return [(process, release) for process, release in rows.tuples()]
