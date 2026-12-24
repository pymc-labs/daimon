"""The away store against the test database: reads, a person's own status, feeds, `/back`."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core._models import AwayReturn, AwayStatus
from daimon.core.away import AwayKind, AwayStatusEntry
from daimon.core.privacy import collect_purge_preview
from daimon.core.purge import purge_principal
from daimon.core.stores import away
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.testing.factories import make_tenant
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

NOW = datetime(2026, 11, 30, 3, 0, tzinfo=UTC)
DAY = timedelta(days=1)


def _entry(user: str, kind: AwayKind, start: int = -1, end: int = 1) -> AwayStatusEntry:
    return AwayStatusEntry(
        platform_user_id=user, kind=kind, starts_at=NOW + start * DAY, ends_at=NOW + end * DAY
    )


async def _read(
    session: AsyncSession, tenant_id: object, *users: str, at: datetime = NOW
) -> dict[str, AwayKind]:
    return await away.away_at(
        session,
        tenant_id=tenant_id,  # type: ignore[arg-type]
        platform="discord",
        user_ids=users,
        now=at,
    )


async def _own(session: AsyncSession, tenant_id: object, user: str, kind: AwayKind) -> None:
    await away.set_own(
        session,
        tenant_id=tenant_id,  # type: ignore[arg-type]
        platform="discord",
        platform_user_id=user,
        kind=kind,
        starts_at=NOW - DAY,
        ends_at=NOW + DAY,
        now=NOW,
    )


async def _count(session: AsyncSession, table: type[AwayStatus] | type[AwayReturn]) -> int:
    return int(await session.scalar(select(func.count()).select_from(table)) or 0)


async def test_one_read_names_who_is_away_and_who_is_limited(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    await _own(db_session, tenant.id, "1", AwayKind.AWAY)
    await _own(db_session, tenant.id, "2", AwayKind.LIMITED)

    found = await _read(db_session, tenant.id, "1", "2", "3")

    assert found == {"1": AwayKind.AWAY, "2": AwayKind.LIMITED}, "a person with none is absent"
    assert await _read(db_session, tenant.id) == {}
    assert await _read(db_session, tenant.id, "1", at=NOW + 2 * DAY) == {}, "a status ends"
    assert await _read(db_session, tenant.id, "1", at=NOW - 2 * DAY) == {}, "and starts"


async def test_away_wins_over_limited_when_both_cover_now(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    await _own(db_session, tenant.id, "1", AwayKind.LIMITED)
    await away.replace_feed(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        source="cal",
        entries=[_entry("1", AwayKind.AWAY)],
        now=NOW,
    )

    assert await _read(db_session, tenant.id, "1") == {"1": AwayKind.AWAY}


async def test_a_status_never_reaches_another_workspace_or_platform(
    db_session: AsyncSession,
) -> None:
    mine = await make_tenant(db_session, platform="discord")
    theirs = await make_tenant(db_session, platform="discord")
    await _own(db_session, mine.id, "1", AwayKind.AWAY)

    assert await _read(db_session, theirs.id, "1") == {}
    other_platform = await away.away_at(
        db_session, tenant_id=mine.id, platform="slack", user_ids=["1"], now=NOW
    )
    assert other_platform == {}


async def test_a_new_away_replaces_the_one_the_person_had(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    await _own(db_session, tenant.id, "1", AwayKind.AWAY)
    await _own(db_session, tenant.id, "1", AwayKind.LIMITED)

    assert await _read(db_session, tenant.id, "1") == {"1": AwayKind.LIMITED}
    assert await _count(db_session, AwayStatus) == 1


async def test_two_own_statuses_for_one_person_cannot_exist(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    row = {
        "tenant_id": tenant.id,
        "platform": "discord",
        "platform_user_id": "1",
        "source": "self",
        "kind": "away",
        "starts_at": NOW,
        "ends_at": NOW + DAY,
    }
    db_session.add(AwayStatus(**row))
    await db_session.flush()
    db_session.add(AwayStatus(**row))
    with pytest.raises(IntegrityError, match="uq_away_statuses_own"):
        await db_session.flush()


async def test_a_feed_replaces_all_its_rows_and_leaves_others_alone(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    other = await make_tenant(db_session, platform="discord")
    await _own(db_session, tenant.id, "9", AwayKind.AWAY)

    async def push(tenant_id: object, source: str, *entries: AwayStatusEntry) -> int:
        return await away.replace_feed(
            db_session,
            tenant_id=tenant_id,  # type: ignore[arg-type]
            platform="discord",
            source=source,
            entries=entries,
            now=NOW,
        )

    assert await push(tenant.id, "cal", _entry("1", AwayKind.AWAY), _entry("2", AwayKind.AWAY)) == 2
    await push(tenant.id, "hr", _entry("3", AwayKind.LIMITED))
    await push(other.id, "cal", _entry("1", AwayKind.AWAY))

    assert await push(tenant.id, "cal", _entry("2", AwayKind.LIMITED)) == 1, "second push"
    assert await push(tenant.id, "cal", _entry("2", AwayKind.LIMITED)) == 1, "the same push again"
    assert await _read(db_session, tenant.id, "1", "2", "3", "9") == {
        "2": AwayKind.LIMITED,
        "3": AwayKind.LIMITED,
        "9": AwayKind.AWAY,
    }, "person 1 left the feed; the other feed and their own status stay"
    assert await _read(db_session, other.id, "1") == {"1": AwayKind.AWAY}, "another workspace"

    assert await push(tenant.id, "cal") == 0, "an empty push clears the feed"
    assert await _read(db_session, tenant.id, "2") == {}


async def test_two_pushes_at_once_leave_one_whole_list(
    db_committing_engine: AsyncEngine,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant_id = (await make_tenant(session, platform="discord")).id

    async def push(session: AsyncSession, user: str) -> None:
        await away.replace_feed(
            session,
            tenant_id=tenant_id,
            platform="discord",
            source="cal",
            entries=[_entry(user, AwayKind.AWAY)],
            now=NOW,
        )

    async def second() -> None:
        async with sessions() as session, session.begin():
            await push(session, "b")

    async with sessions() as first:
        await first.begin()
        await push(first, "a")
        waiting = asyncio.create_task(second())
        async with sessions() as probe:
            for _ in range(200):  # until the second push waits on the first's lock
                stmt = text(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
                )
                if await probe.scalar(stmt):
                    break
                await probe.rollback()
                await asyncio.sleep(0.01)
            else:
                pytest.fail("the second push never waited for the first")
        await first.commit()
    await waiting

    async with sessions() as session:
        users = (
            await session.scalars(
                select(AwayStatus.platform_user_id).where(AwayStatus.tenant_id == tenant_id)
            )
        ).all()
    assert users == ["b"], "the later push replaced the earlier one whole"


async def test_a_feed_cannot_write_the_name_self(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    with pytest.raises(ValueError, match="people's own"):
        await away.replace_feed(
            db_session, tenant_id=tenant.id, platform="discord", source="self", entries=[], now=NOW
        )


async def test_back_ends_their_own_status_and_says_whether_there_was_one(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    await _own(db_session, tenant.id, "1", AwayKind.AWAY)

    async def back(user: str) -> bool:
        return await away.end_own(
            db_session, tenant_id=tenant.id, platform="discord", platform_user_id=user, now=NOW
        )

    assert await back("1") is True
    assert await _read(db_session, tenant.id, "1") == {}
    assert await back("1") is False, "nothing left to end"
    assert await back("2") is False
    assert await _count(db_session, AwayReturn) == 1, "only a real return leaves a marker"


async def test_back_ends_a_status_that_has_not_started_yet(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    await away.set_own(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        platform_user_id="1",
        kind=AwayKind.AWAY,
        starts_at=NOW + DAY,
        ends_at=NOW + 2 * DAY,
        now=NOW,
    )

    assert await away.end_own(
        db_session, tenant_id=tenant.id, platform="discord", platform_user_id="1", now=NOW
    )
    assert await _read(db_session, tenant.id, "1", at=NOW + DAY) == {}


async def test_back_holds_against_a_feed_that_pushes_the_same_entry_again(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")

    async def push(*entries: AwayStatusEntry) -> None:
        await away.replace_feed(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            source="cal",
            entries=entries,
            now=NOW,
        )

    await push(_entry("1", AwayKind.AWAY, start=-3, end=5))
    assert await _read(db_session, tenant.id, "1") == {"1": AwayKind.AWAY}

    assert await away.end_own(
        db_session, tenant_id=tenant.id, platform="discord", platform_user_id="1", now=NOW
    ), "a feed's status counts as something to end"
    assert await _read(db_session, tenant.id, "1") == {}
    await push(_entry("1", AwayKind.AWAY, start=-3, end=5))
    assert await _read(db_session, tenant.id, "1") == {}, "the same entry, pushed again"

    await push(_entry("1", AwayKind.AWAY, start=-3, end=5), _entry("1", AwayKind.LIMITED, 1, 4))
    assert await _read(db_session, tenant.id, "1", at=NOW + 2 * DAY) == {"1": AwayKind.LIMITED}, (
        "a later entry of the feed applies"
    )
    await _own(db_session, tenant.id, "1", AwayKind.AWAY)
    assert await _read(db_session, tenant.id, "1") == {"1": AwayKind.AWAY}, "so does a new /away"


async def test_a_write_deletes_what_ended_over_thirty_days_ago(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    other = await make_tenant(db_session, platform="discord")
    old_end, recent_end = NOW - timedelta(days=31), NOW - timedelta(days=29)
    for tenant_id, user, end in (
        (tenant.id, "old", old_end),
        (tenant.id, "recent", recent_end),
        (other.id, "old", old_end),
    ):
        db_session.add(
            AwayStatus(
                tenant_id=tenant_id,
                platform="discord",
                platform_user_id=user,
                source="cal",
                kind="away",
                starts_at=end - DAY,
                ends_at=end,
            )
        )
    await db_session.flush()

    await _own(db_session, tenant.id, "1", AwayKind.AWAY)

    left = (
        await db_session.execute(select(AwayStatus.platform_user_id, AwayStatus.tenant_id))
    ).all()
    assert sorted((user, tid == tenant.id) for user, tid in left) == [
        ("1", True),
        ("old", False),
        ("recent", True),
    ], "the old row of this workspace goes; another workspace's waits for its own write"


async def test_an_old_back_marker_goes_unless_a_status_it_hides_remains(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    old = NOW - timedelta(days=40)
    for user in ("free", "held"):
        db_session.add(
            AwayReturn(tenant_id=tenant.id, platform="discord", platform_user_id=user, back_at=old)
        )
    db_session.add(
        AwayStatus(
            tenant_id=tenant.id,
            platform="discord",
            platform_user_id="held",
            source="cal",
            kind="away",
            starts_at=old - DAY,
            ends_at=NOW + 90 * DAY,
        )
    )
    await db_session.flush()

    await _own(db_session, tenant.id, "1", AwayKind.AWAY)

    users = (await db_session.scalars(select(AwayReturn.platform_user_id))).all()
    assert users == ["held"], "a long leave keeps its marker, so it stays hidden"


async def test_erasing_a_person_removes_their_statuses_and_marker_only(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    await _own(db_session, tenant.id, "1", AwayKind.AWAY)
    await away.replace_feed(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        source="cal",
        entries=[_entry("1", AwayKind.LIMITED), _entry("2", AwayKind.LIMITED)],
        now=NOW,
    )
    await away.end_own(
        db_session, tenant_id=tenant.id, platform="discord", platform_user_id="1", now=NOW
    )
    who = {"tenant_id": tenant.id, "platform": "discord", "platform_user_id": "1"}

    assert await away.count_for_platform_user(db_session, **who) == 2, "a feed row and the marker"
    assert await away.delete_for_platform_user(db_session, **who) == 2

    assert await away.count_for_platform_user(db_session, **who) == 0
    assert await _read(db_session, tenant.id, "2") == {"2": AwayKind.LIMITED}


async def test_the_database_refuses_an_unknown_kind_and_a_backwards_period(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    row = {
        "tenant_id": tenant.id,
        "platform": "discord",
        "platform_user_id": "1",
        "source": "cal",
        "kind": "away",
        "starts_at": NOW,
        "ends_at": NOW + DAY,
    }
    for change, name in (
        ({"kind": "busy"}, "ck_away_statuses_kind"),
        ({"ends_at": NOW}, "ck_away_statuses_span"),
    ):
        async with db_session.begin_nested():
            db_session.add(AwayStatus(**(row | change)))
            with pytest.raises(IntegrityError, match=name):
                await db_session.flush()
            db_session.expunge_all()


async def test_a_privacy_purge_previews_and_erases_the_persons_away_rows(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="1"
    )
    await _own(db_session, tenant.id, "1", AwayKind.AWAY)
    await _own(db_session, tenant.id, "2", AwayKind.AWAY)
    await away.end_own(
        db_session, tenant_id=tenant.id, platform="discord", platform_user_id="1", now=NOW
    )
    await _own(db_session, tenant.id, "1", AwayKind.LIMITED)
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=principal.account_id)
    report = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=principal.id, kind="platform"
    )

    assert preview.away_statuses.count == 2, "their status and their back marker"
    assert report.db.away_statuses == 2
    assert await _read(db_session, tenant.id, "1", "2") == {"2": AwayKind.AWAY}, "others stay"
