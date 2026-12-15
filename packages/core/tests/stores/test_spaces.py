"""Store for a workspace's Spaces: ids the database agrees with, rooms, readiness to switch
on, the operator's decisions, and the release guard the later drop of the agent key needs."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from daimon.core._models import Space, SpaceRoom, SpaceSchemaFloor
from daimon.core.stores import space_release
from daimon.core.stores import spaces as store
from daimon.core.stores.space_release import AGENT_KEY_LEVEL, SPACE_KEY_LEVEL, ReleaseTooOld
from daimon.testing.factories import make_tenant
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

NOW = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)


async def test_ids_match_the_database_and_rooms_find_their_space(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    in_sql = (
        await db_session.execute(
            text("SELECT md5('ws:' || :t)::uuid, md5('set:' || :t || ':name:' || 'helper')::uuid"),
            {"t": str(tenant.id)},
        )
    ).one()
    room_set = store.room_set_id(tenant.id, "helper")
    assert tuple(in_sql) == (store.workspace_space_id(tenant.id), room_set)
    db_session.add(
        Space(id=room_set, tenant_id=tenant.id, kind="room_set", label="rooms of helper")
    )
    await db_session.flush()
    db_session.add(SpaceRoom(tenant_id=tenant.id, channel_id="10", space_id=room_set))
    await db_session.flush()
    assert await store.space_of_room(db_session, tenant_id=tenant.id, channel_id="10") == room_set
    assert await store.space_of_room(db_session, tenant_id=tenant.id, channel_id="11") is None


async def test_a_workspace_is_ready_only_when_checked_since_it_was_prepared(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    assert not store.ready(await store.status_of(db_session, tenant_id=tenant.id))
    assert not await store.mark_verified(db_session, tenant_id=tenant.id, now=NOW)
    await store.mark_prepared(db_session, tenant_id=tenant.id, default_agent_name="main", now=NOW)
    assert not store.ready(await store.status_of(db_session, tenant_id=tenant.id))
    assert await store.mark_verified(db_session, tenant_id=tenant.id, now=NOW)
    status = await store.status_of(db_session, tenant_id=tenant.id)
    assert store.ready(status)
    assert status is not None
    status.stale_reason = "default agent changed to other"
    await db_session.flush()
    assert not store.ready(status)
    assert not await store.mark_verified(db_session, tenant_id=tenant.id, now=NOW)
    later = NOW + timedelta(hours=1)
    await store.mark_prepared(
        db_session, tenant_id=tenant.id, default_agent_name="other", now=later
    )
    db_session.expire_all()
    status = await store.status_of(db_session, tenant_id=tenant.id)
    assert status is not None and status.stale_reason is None and not store.ready(status), (
        "preparing again needs a new check"
    )


async def test_a_later_decision_replaces_an_earlier_one(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    for decision in ("keep", "share_across_spaces"):
        await store.record_decision(
            db_session,
            tenant_id=tenant.id,
            difference_key="key:https://x",
            decision=decision,
            target_space_id=None,
            decided_by="operator",
        )
    db_session.expire_all()
    found = await store.decisions(db_session, tenant_id=tenant.id)
    assert {k: v.decision for k, v in found.items()} == {"key:https://x": "share_across_spaces"}


async def test_a_process_below_the_floor_refuses_and_the_drop_sees_who_is_running(
    db_session: AsyncSession,
) -> None:
    db_session.add(SpaceSchemaFloor(one=True, min_level=AGENT_KEY_LEVEL))
    await db_session.flush()
    await space_release.record_boot(
        db_session, process="mcp@host:1", release="r1", level=AGENT_KEY_LEVEL
    )
    await space_release.record_boot(
        db_session, process="web@host:2", release="r2", level=SPACE_KEY_LEVEL
    )
    since = datetime.now(UTC) - timedelta(minutes=15)
    assert await space_release.running_below(
        db_session, level=SPACE_KEY_LEVEL, seen_since=since
    ) == [("mcp@host:1", "r1")]
    await space_release.heartbeat(db_session, process="mcp@host:1")
    await space_release.stopped(db_session, process="mcp@host:1")
    assert (
        await space_release.running_below(db_session, level=SPACE_KEY_LEVEL, seen_since=since) == []
    )
    await db_session.execute(update(SpaceSchemaFloor).values(min_level=SPACE_KEY_LEVEL))
    with pytest.raises(ReleaseTooOld) as refused:
        await space_release.record_boot(
            db_session, process="mcp@host:3", release="r1", level=AGENT_KEY_LEVEL
        )
    assert refused.value.floor == SPACE_KEY_LEVEL


async def test_writing_named_pins_locks_each_room_it_pins_or_unpins(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    """`put_named_spaces` holds every room pinned to a named Space now and every room it
    pins (`space_lock_rooms`, migration `0263_named_space_pins_stay`) until it commits, so an
    agent pin change on one of them waits on nothing and leaves it alone. Needs a test
    database at that migration."""
    tenant = await make_tenant(db_session)
    north = store.named_space_id(tenant.id, "north")
    db_session.add(Space(id=north, tenant_id=tenant.id, kind="space", label="north"))
    await db_session.flush()
    db_session.add(SpaceRoom(tenant_id=tenant.id, channel_id="20", space_id=north))
    await db_session.flush()
    await store.put_named_spaces(db_session, tenant_id=tenant.id, rooms={"north": ("21",)})

    async def free(room: str) -> bool:
        async with db_committing_engine.connect() as other:
            return bool(
                await other.scalar(
                    text("SELECT pg_try_advisory_xact_lock(space_room_key(:t, :r))"),
                    {"t": tenant.id, "r": room},
                )
            )

    assert not await free("20"), "unpinned by this write"
    assert not await free("21"), "pinned by this write"
    assert await free("22"), "untouched"


async def test_a_room_put_in_a_room_set_before_the_lock_is_refused(
    db_session: AsyncSession,
) -> None:
    """The caller checked the rooms before `put_named_spaces` locked them; it looks again."""
    tenant = await make_tenant(db_session)
    kept = store.room_set_id(tenant.id, "helper")
    db_session.add(
        Space(
            id=kept,
            tenant_id=tenant.id,
            kind="room_set",
            label="rooms of helper",
            pinned_agent_name="helper",
        )
    )
    await db_session.flush()
    db_session.add(SpaceRoom(tenant_id=tenant.id, channel_id="30", space_id=kept))
    await db_session.flush()
    with pytest.raises(store.RoomKeptForAgent, match="room 30 is kept for the agent 'helper'"):
        await store.put_named_spaces(db_session, tenant_id=tenant.id, rooms={"north": ("30",)})
    ids = await store.space_ids(db_session, tenant_id=tenant.id)
    assert ids.named == {} and ids.pinned == {"30": kept}
