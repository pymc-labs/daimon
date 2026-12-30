"""Store for away statuses: the I/O only; `daimon.core.away` holds the rules.

Every write also deletes the tenant's statuses that ended more than `KEEP_ENDED` ago, so
nothing sweeps them separately. Callers own the transaction.
"""

from __future__ import annotations

import uuid
from collections import defaultdict
from collections.abc import Collection, Sequence
from datetime import datetime

from daimon.core._models import AwayReturn, AwayStatus
from daimon.core.away import (
    KEEP_ENDED,
    SELF_SOURCE,
    AwayKind,
    AwayStatusEntry,
    AwayWindow,
    kind_at,
)
from daimon.core.stores.audience_facts import read_channel_facts
from sqlalchemy import and_, delete, exists, func, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession


async def away_in_room(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    parent_id: str | None,
    public_thread: bool,
    user_ids: Collection[str],
    now: datetime,
) -> dict[str, AwayKind]:
    """Who of `user_ids` is away or limited, as this room may be told: nobody unless the room
    is known to be internal. A thread names its channel as `parent_id`."""
    found = await away_at(
        session, tenant_id=tenant_id, platform=platform, user_ids=user_ids, now=now
    )
    if not found:
        return {}
    room = await read_channel_facts(
        session,
        tenant_id=tenant_id,
        channel_id=channel_id,
        now=now,
        parent_id=parent_id,
        public_thread=public_thread,
    )
    return found if room.known and not room.contained else {}


async def away_at(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    user_ids: Collection[str],
    now: datetime,
) -> dict[str, AwayKind]:
    """Who of `user_ids` is away or limited at `now`, in one query. Others are absent."""
    if not user_ids:
        return {}
    rows = await session.execute(
        select(
            AwayStatus.platform_user_id,
            AwayStatus.source,
            AwayStatus.kind,
            AwayStatus.starts_at,
            AwayStatus.ends_at,
            AwayReturn.back_at,
        )
        .outerjoin(
            AwayReturn,
            and_(
                AwayReturn.tenant_id == AwayStatus.tenant_id,
                AwayReturn.platform == AwayStatus.platform,
                AwayReturn.platform_user_id == AwayStatus.platform_user_id,
            ),
        )
        .where(
            AwayStatus.tenant_id == tenant_id,
            AwayStatus.platform == platform,
            AwayStatus.platform_user_id.in_(list(user_ids)),
            AwayStatus.starts_at <= now,
            AwayStatus.ends_at > now,
        )
    )
    windows: dict[str, list[AwayWindow]] = defaultdict(list)
    back: dict[str, datetime | None] = {}
    for user_id, source, kind, starts_at, ends_at, back_at in rows.tuples():
        windows[user_id].append(AwayWindow(source, AwayKind(kind), starts_at, ends_at))
        back[user_id] = back_at
    found = {
        user_id: kind_at(own, now=now, back_at=back[user_id]) for user_id, own in windows.items()
    }
    return {user_id: kind for user_id, kind in found.items() if kind is not None}


async def set_own(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    platform_user_id: str,
    kind: AwayKind,
    starts_at: datetime,
    ends_at: datetime,
    now: datetime,
) -> None:
    """Make this the person's own status, replacing the one they had."""
    await _forget_ended(session, tenant_id=tenant_id, now=now)
    await _delete_own(session, tenant_id, platform, platform_user_id)
    session.add(
        AwayStatus(
            tenant_id=tenant_id,
            platform=platform,
            platform_user_id=platform_user_id,
            source=SELF_SOURCE,
            kind=kind.value,
            starts_at=starts_at,
            ends_at=ends_at,
        )
    )
    await session.flush()


async def end_own(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    platform_user_id: str,
    now: datetime,
) -> bool:
    """The person is back: drop their own statuses and ignore the feeds' that already started.

    False, and nothing written, when they had no status now or ahead.
    """
    holding = await away_at(
        session, tenant_id=tenant_id, platform=platform, user_ids=[platform_user_id], now=now
    )
    dropped = await _delete_own(session, tenant_id, platform, platform_user_id)
    if not holding and not dropped:
        return False
    await _forget_ended(session, tenant_id=tenant_id, now=now)
    await session.execute(
        insert(AwayReturn)
        .values(
            tenant_id=tenant_id, platform=platform, platform_user_id=platform_user_id, back_at=now
        )
        .on_conflict_do_update(
            index_elements=[AwayReturn.tenant_id, AwayReturn.platform, AwayReturn.platform_user_id],
            set_={"back_at": now},
        )
    )
    return True


async def replace_feed(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    source: str,
    entries: Sequence[AwayStatusEntry],
    now: datetime,
) -> int:
    """Make `entries` all of the feed's statuses for the tenant; the count stored.

    One transaction in the caller's session, so a repeated push leaves the same rows.
    """
    if source == SELF_SOURCE:
        raise ValueError("a feed cannot write the people's own statuses")
    # Two pushes of one source at once must leave one of them, not both: the second waits.
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"away_feed:{tenant_id}:{source}"},
    )
    await _forget_ended(session, tenant_id=tenant_id, now=now)
    await session.execute(
        delete(AwayStatus).where(AwayStatus.tenant_id == tenant_id, AwayStatus.source == source)
    )
    session.add_all(
        AwayStatus(
            tenant_id=tenant_id,
            platform=platform,
            platform_user_id=entry.platform_user_id,
            source=source,
            kind=entry.kind.value,
            starts_at=entry.starts_at,
            ends_at=entry.ends_at,
        )
        for entry in entries
    )
    await session.flush()
    return len(entries)


async def _delete_own(
    session: AsyncSession, tenant_id: uuid.UUID, platform: str, platform_user_id: str
) -> int:
    done = await session.execute(
        delete(AwayStatus)
        .where(
            AwayStatus.tenant_id == tenant_id,
            AwayStatus.platform == platform,
            AwayStatus.platform_user_id == platform_user_id,
            AwayStatus.source == SELF_SOURCE,
        )
        .returning(AwayStatus.id)
    )
    return len(done.all())


async def _forget_ended(session: AsyncSession, *, tenant_id: uuid.UUID, now: datetime) -> None:
    """Delete statuses that ended long ago, and `/back` markers nothing depends on any more.

    A marker matters while a status that started at or before it can still be pushed or kept:
    one that still has such a status stays.
    """
    cutoff = now - KEEP_ENDED
    await session.execute(
        delete(AwayStatus).where(AwayStatus.tenant_id == tenant_id, AwayStatus.ends_at < cutoff)
    )
    covered = exists().where(
        AwayStatus.tenant_id == AwayReturn.tenant_id,
        AwayStatus.platform == AwayReturn.platform,
        AwayStatus.platform_user_id == AwayReturn.platform_user_id,
        AwayStatus.starts_at <= AwayReturn.back_at,
    )
    await session.execute(
        delete(AwayReturn).where(
            AwayReturn.tenant_id == tenant_id, AwayReturn.back_at < cutoff, ~covered
        )
    )


async def count_for_platform_user(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, platform_user_id: str
) -> int:
    """The person's statuses and their `/back` marker."""
    statuses = await session.scalar(
        select(func.count())
        .select_from(AwayStatus)
        .where(
            AwayStatus.tenant_id == tenant_id,
            AwayStatus.platform == platform,
            AwayStatus.platform_user_id == platform_user_id,
        )
    )
    marker = await session.scalar(
        select(func.count())
        .select_from(AwayReturn)
        .where(
            AwayReturn.tenant_id == tenant_id,
            AwayReturn.platform == platform,
            AwayReturn.platform_user_id == platform_user_id,
        )
    )
    return int(statuses or 0) + int(marker or 0)


async def delete_for_platform_user(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, platform_user_id: str
) -> int:
    """Erase the person's statuses, from every source, and their `/back` marker."""
    statuses = await session.execute(
        delete(AwayStatus)
        .where(
            AwayStatus.tenant_id == tenant_id,
            AwayStatus.platform == platform,
            AwayStatus.platform_user_id == platform_user_id,
        )
        .returning(AwayStatus.id)
    )
    marker = await session.execute(
        delete(AwayReturn)
        .where(
            AwayReturn.tenant_id == tenant_id,
            AwayReturn.platform == platform,
            AwayReturn.platform_user_id == platform_user_id,
        )
        .returning(AwayReturn.platform_user_id)
    )
    return len(statuses.all()) + len(marker.all())
