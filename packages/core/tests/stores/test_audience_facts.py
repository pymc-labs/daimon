"""Room facts per server: one complete set, or unknown."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
import structlog
from daimon.core._models import DiscordChannelAudience
from daimon.core.audience_facts import UNKNOWN_FACTS, RoomFacts
from daimon.core.ids import TenantId
from daimon.core.stores import audience_facts as store
from daimon.core.stores.audience_facts import StoredRoom
from daimon.testing.factories import make_tenant
from sqlalchemy import event as sa_event
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

NOW = datetime(2026, 5, 1, tzinfo=UTC)
LATER = NOW + timedelta(seconds=30)
OPEN = RoomFacts(False, False, 0, 0)
CONTAINED = RoomFacts(True, False, 2, 0)
NARROW = RoomFacts(False, True, 0, 4)
MARKED = RoomFacts(False, False, 2, 0, team_by_mark=True)


async def _publish(session: AsyncSession, tenant_id: uuid.UUID, *, at: datetime = NOW) -> int:
    return await store.publish_facts(
        session,
        tenant_id=tenant_id,
        rooms={
            "1": StoredRoom(OPEN),
            "2": StoredRoom(CONTAINED),
            "3": StoredRoom(NARROW),
            "4": StoredRoom(MARKED),
            "9": StoredRoom(UNKNOWN_FACTS),
        },
        now=at,
        fresh_until=at + timedelta(seconds=180),
    )


async def _read(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    channel: str,
    at: datetime = LATER,
    parent_id: str | None = None,
    public_thread: bool = False,
) -> RoomFacts:
    return await store.read_channel_facts(
        session,
        tenant_id=tenant_id,
        channel_id=channel,
        now=at,
        parent_id=parent_id,
        public_thread=public_thread,
    )


async def test_a_published_set_is_read_per_room_and_unknown_rooms_are_not_written(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3001")
    await _publish(db_session, tenant.id)

    assert await _read(db_session, tenant.id, "1") == RoomFacts(False, False)
    assert await _read(db_session, tenant.id, "2") == RoomFacts(True, False)
    assert await _read(db_session, tenant.id, "3") == RoomFacts(False, True)
    assert await _read(db_session, tenant.id, "9") == UNKNOWN_FACTS
    assert await _read(db_session, tenant.id, "404") == UNKNOWN_FACTS, "no row is unknown"
    assert await _read(db_session, tenant.id, "4") == RoomFacts(False, False, team_by_mark=True)
    listed = await store.list_channel_facts(db_session, tenant_id=tenant.id)
    assert [r.channel_id for r in listed] == ["1", "2", "3", "4"]
    assert [r.team_by_mark for r in listed] == [False, False, False, True]
    rows = await store.read_channel_rows(
        db_session, tenant_id=tenant.id, channel_ids=["1", "2", "3", "4"], now=LATER
    )
    assert rows == {
        "1": (False, False, False),
        "2": (True, False, False),
        "3": (False, True, False),
        "4": (False, False, True),
    }


async def test_a_server_with_no_state_is_unknown(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3002")

    assert await _read(db_session, tenant.id, "1") == UNKNOWN_FACTS
    assert await store.read_status(db_session, tenant_id=tenant.id, now=NOW) is None


async def test_marking_unknown_and_expiry_make_every_room_unknown(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3003")
    await _publish(db_session, tenant.id)

    assert await _read(db_session, tenant.id, "1", NOW + timedelta(seconds=181)) == UNKNOWN_FACTS, (
        "past fresh_until"
    )
    await store.mark_unknown(db_session, tenant_id=tenant.id, now=LATER)
    assert await _read(db_session, tenant.id, "1") == UNKNOWN_FACTS
    status = await store.read_status(db_session, tenant_id=tenant.id, now=LATER)
    assert status is not None and not status.complete and not status.usable


async def test_a_new_publish_replaces_the_old_set_under_a_new_generation(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3004")
    first = await _publish(db_session, tenant.id)
    await store.publish_facts(
        db_session,
        tenant_id=tenant.id,
        rooms={"5": StoredRoom(CONTAINED)},
        now=LATER,
        fresh_until=LATER + timedelta(seconds=180),
    )
    status = await store.read_status(db_session, tenant_id=tenant.id, now=LATER)

    assert status is not None and status.generation > first and status.usable
    assert await _read(db_session, tenant.id, "1") == UNKNOWN_FACTS, "the old set is gone"
    assert (await _read(db_session, tenant.id, "5")).contained


async def test_renewal_extends_only_its_own_fresh_set_and_never_revives_a_lapsed_one(
    db_session: AsyncSession,
) -> None:
    fresh = await make_tenant(db_session, platform="discord", workspace_id="3005")
    lapsed = await make_tenant(db_session, platform="discord", workspace_id="3006")
    unknown = await make_tenant(db_session, platform="discord", workspace_id="3007")
    replaced = await make_tenant(db_session, platform="discord", workspace_id="3008")
    generations = {
        fresh.id: await _publish(db_session, fresh.id),
        lapsed.id: await _publish(db_session, lapsed.id, at=NOW - timedelta(seconds=400)),
        unknown.id: await _publish(db_session, unknown.id),
        replaced.id: await _publish(db_session, replaced.id),
    }
    await store.mark_unknown(db_session, tenant_id=unknown.id, now=NOW)
    await _publish(db_session, replaced.id)  # a newer set than the one being renewed

    renewed = {
        tenant_id
        for tenant_id, generation in generations.items()
        if await store.renew_fresh_until(
            db_session,
            tenant_id=tenant_id,
            generation=generation,
            fresh_until=LATER + timedelta(seconds=180),
            now=LATER,
        )
    }

    assert renewed == {fresh.id}
    later = NOW + timedelta(seconds=200)
    assert await _read(db_session, fresh.id, "1", later) == RoomFacts(False, False)
    assert await _read(db_session, lapsed.id, "1", later) == UNKNOWN_FACTS
    assert await _read(db_session, replaced.id, "1", later) == UNKNOWN_FACTS, "not its own set"


async def _rows(
    session: AsyncSession, tenant_id: uuid.UUID
) -> dict[tuple[str, int], tuple[bool, bool, bool, datetime]]:
    """Every room row of the server, of any generation: what a write left behind."""
    rows = await session.execute(
        select(DiscordChannelAudience).where(DiscordChannelAudience.tenant_id == tenant_id)
    )
    return {
        (r.channel_id, r.generation): (r.contained, r.narrow, r.team_by_mark, r.computed_at)
        for r in rows.scalars()
    }


async def test_closing_rooms_in_place_keeps_the_set_and_only_ever_closes(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3014")
    generation = await _publish(db_session, tenant.id)

    assert await store.close_rooms(
        db_session,
        tenant_id=tenant.id,
        generation=generation,
        rows={
            "1": (True, False, False),  # closes
            "2": (False, False, False),  # asks to open: stays contained
            "4": (False, False, False),  # loses its mark
            "77": (True, True, False),  # no row: none is added
        },
        removed=["3"],
        now=LATER,
    )
    status = await store.read_status(db_session, tenant_id=tenant.id, now=LATER)
    assert status is not None and status.usable
    assert status.generation == generation, "the same set"
    assert status.fresh_until == NOW + timedelta(seconds=180)
    assert await _read(db_session, tenant.id, "1") == RoomFacts(True, False)
    assert await _read(db_session, tenant.id, "2") == RoomFacts(True, False)
    assert await _read(db_session, tenant.id, "3") == UNKNOWN_FACTS, "removed: unknown"
    assert await _read(db_session, tenant.id, "4") == RoomFacts(False, False)
    assert await _read(db_session, tenant.id, "77") == UNKNOWN_FACTS
    rows = await _rows(db_session, tenant.id)
    assert sorted(rows) == [("1", generation), ("2", generation), ("4", generation)]
    assert rows[("1", generation)][3] == LATER, "computed_at moves with the close"

    later = LATER + timedelta(seconds=180)
    assert await store.renew_fresh_until(
        db_session, tenant_id=tenant.id, generation=generation, fresh_until=later, now=LATER
    ), "renewal carries on with the same set"
    assert await _read(db_session, tenant.id, "1", NOW + timedelta(seconds=200)) == RoomFacts(
        True, False
    )


@pytest.mark.parametrize("after", ["retired", "replaced", "never_published"])
async def test_closing_rooms_writes_nothing_unless_its_set_still_stands(
    db_session: AsyncSession, after: str
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3015")
    generation = 1
    if after != "never_published":
        generation = await _publish(db_session, tenant.id)
    if after == "retired":
        await store.retire_facts(db_session, tenant_id=tenant.id, now=NOW)
    elif after == "replaced":
        await _publish(db_session, tenant.id, at=LATER)
    before = await _rows(db_session, tenant.id)

    assert not await store.close_rooms(
        db_session,
        tenant_id=tenant.id,
        generation=generation,
        rows={"1": (True, True, False)},
        removed=["2"],
        now=LATER,
    )
    assert await _rows(db_session, tenant.id) == before, "nothing written"


async def _mark(session: AsyncSession, tenant_id: uuid.UUID) -> store.MainMark:
    return (await store.published_mark(session, tenant_id=TenantId(tenant_id)))[0]


async def test_each_writer_of_mains_facts_moves_its_mark(db_session: AsyncSession) -> None:
    """A publish and each withdrawal move the generation; a close in place moves the change
    counter only when it counts, even when no room closes, and keeps the generation."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3016")
    generation = await _publish(db_session, tenant.id)
    assert await _mark(db_session, tenant.id) == (generation, 0)

    async def close(*, count: bool, rows: dict[str, tuple[bool, bool, bool]]) -> None:
        assert await store.close_rooms(
            db_session, tenant_id=tenant.id, generation=generation, rows=rows, removed=[],
            now=LATER,
        )  # fmt: skip
        if count:
            await store.count_change(db_session, tenant_id=TenantId(tenant.id))

    await close(count=True, rows={})
    assert await _mark(db_session, tenant.id) == (generation, 1), "nothing closed, counted"
    await close(count=True, rows={"1": (True, False, False)})
    assert await _mark(db_session, tenant.id) == (generation, 2)
    await close(count=False, rows={"2": (True, True, False)})
    assert await _mark(db_session, tenant.id) == (generation, 2), "not counting: no move"

    withdrawals = {
        "retire_facts": lambda: store.retire_facts(db_session, tenant_id=tenant.id, now=LATER),
        "mark_unknown": lambda: store.mark_unknown(db_session, tenant_id=tenant.id, now=LATER),
        "mark_all_unknown": lambda: store.mark_all_unknown(db_session, now=LATER),
    }
    for name, withdraw in withdrawals.items():
        before = await _mark(db_session, tenant.id)
        await _publish(db_session, tenant.id)
        published = await _mark(db_session, tenant.id)
        assert published == (before[0] + 1, before[1]), "a publish keeps the counter"
        await withdraw()
        assert await _mark(db_session, tenant.id) == (published[0] + 1, published[1]), name


async def test_a_renewal_moves_no_mark(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3017")
    generation = await _publish(db_session, tenant.id)
    await store.count_change(db_session, tenant_id=TenantId(tenant.id))
    before = await _mark(db_session, tenant.id)

    assert await store.renew_fresh_until(
        db_session,
        tenant_id=tenant.id,
        generation=generation,
        fresh_until=LATER + timedelta(seconds=180),
        now=LATER,
    )
    assert await _mark(db_session, tenant.id) == before == (generation, 1)


async def test_close_rooms_without_count_writes_todays_rows_only(db_session: AsyncSession) -> None:
    """A close runs the statements it ran before the counter existed: the state row's lock
    and the room rows. Counting adds one UPDATE of the state row's counter, in the same
    transaction, and nothing else."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3018")
    generation = await _publish(db_session, tenant.id)
    engine = (await db_session.connection()).sync_engine

    async def statements(*, count: bool) -> list[str]:
        seen: list[str] = []

        def before(_c: object, _cur: object, statement: str, *_rest: object) -> None:
            seen.append(" ".join(statement.split()))

        sa_event.listen(engine, "before_cursor_execute", before)
        try:
            assert await store.close_rooms(
                db_session, tenant_id=tenant.id, generation=generation,
                rows={"1": (True, False, False)}, removed=["3"], now=LATER,
            )  # fmt: skip
            if count:
                await store.count_change(db_session, tenant_id=TenantId(tenant.id))
        finally:
            sa_event.remove(engine, "before_cursor_execute", before)
        return seen

    today = await statements(count=False)
    assert [s.split(" ", 1)[0] for s in today] == ["SELECT", "UPDATE", "DELETE"], today
    assert today[0].endswith("FOR UPDATE")
    assert not any(s.startswith("UPDATE discord_audience_state") for s in today)
    counted = await statements(count=True)
    assert counted[:-1] == today, counted
    assert counted[-1].startswith("UPDATE discord_audience_state SET changes="), counted


async def test_an_uncached_thread_takes_contained_from_its_parent_and_is_narrow(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3008")
    await _publish(db_session, tenant.id)

    assert await _read(db_session, tenant.id, "70", parent_id="2") == RoomFacts(True, True)
    assert await _read(db_session, tenant.id, "70", parent_id="1") == RoomFacts(False, True)
    assert await _read(db_session, tenant.id, "70", parent_id="404") == UNKNOWN_FACTS
    # A thread of a marked room is not team by mark: it is narrow, and the parent is not contained.
    assert await _read(db_session, tenant.id, "70", parent_id="4") == RoomFacts(False, True)


async def test_a_public_thread_with_no_row_takes_both_facts_from_its_parent(
    db_session: AsyncSession,
) -> None:
    """What the next reconcile writes (`compute_room_facts`); a private or unknown kind stays narrow."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3009")
    await _publish(db_session, tenant.id)

    async def public(parent: str) -> RoomFacts:
        return await _read(db_session, tenant.id, "70", parent_id=parent, public_thread=True)

    assert await public("1") == RoomFacts(False, False)
    assert await public("2") == RoomFacts(True, False)
    assert await public("3") == RoomFacts(False, True)
    assert await public("4") == RoomFacts(False, False, team_by_mark=True), "the mark follows"
    assert await public("404") == UNKNOWN_FACTS, "a parent with no row stays unknown"
    # Private (public_thread False): contained from the parent, always narrow.
    assert await _read(db_session, tenant.id, "70", parent_id="1") == RoomFacts(False, True)


async def test_a_place_and_the_mark_that_keeps_it_from_contained_come_from_one_read(
    db_session: AsyncSession,
) -> None:
    """A thread never takes its room's mark, but the mark is why it is not contained. The
    signed room needs both, of one generation."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3010")
    await _publish(db_session, tenant.id)

    async def marked(channel: str, parent: str | None = None, public: bool = False) -> bool:
        _, by_mark = await store.read_place_facts(
            db_session, tenant_id=tenant.id, channel_id=channel, now=NOW,
            parent_id=parent, public_thread=public,
        )  # fmt: skip
        return by_mark

    assert await marked("4"), "the room itself"
    assert await marked("70", "4"), "a thread with no row, private or of unknown kind"
    assert await marked("70", "4", public=True), "a public thread with no row"
    assert await marked("1", "4"), "a stored place under the marked room"
    assert not await marked("1") and not await marked("70", "1") and not await marked("70", "404")


async def test_retiring_writes_nothing_for_a_server_without_facts(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3009")
    assert not await store.retire_facts(db_session, tenant_id=tenant.id, now=NOW)

    assert await store.read_status(db_session, tenant_id=tenant.id, now=NOW) is None
    await _publish(db_session, tenant.id)
    assert await store.retire_facts(db_session, tenant_id=tenant.id, now=NOW), "withdrawn"
    assert not await store.retire_facts(db_session, tenant_id=tenant.id, now=NOW), "once"
    await _publish(db_session, tenant.id)
    await store.mark_all_unknown(db_session, now=LATER)
    assert await _read(db_session, tenant.id, "1") == UNKNOWN_FACTS


async def test_known_survives_a_database_round_trip_for_every_kind_of_row(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3010")
    await _publish(db_session, tenant.id)

    open_, contained, narrow, unknown = [
        await _read(db_session, tenant.id, channel) for channel in ("1", "2", "3", "9")
    ]

    assert [f.known for f in (open_, contained, narrow, unknown)] == [True, True, True, False]
    assert (open_.contained, open_.narrow) == (False, False), "a stored open row is known"
    assert (narrow.contained, narrow.narrow) == (False, True)
    assert not (await _read(db_session, tenant.id, "404")).known
    assert (await _read(db_session, tenant.id, "70", parent_id="1")).known, "from the parent"


def _status(**kw: object) -> store.AudienceStatus:
    base = dict(complete=True, generation=1, fresh_until=NOW, updated_at=NOW, usable=False)
    return store.AudienceStatus(**{**base, **kw})  # type: ignore[arg-type]


def test_a_publish_is_expected_only_soon_after_a_retire_or_a_lapse() -> None:
    soon = NOW + timedelta(seconds=5)
    late = NOW + timedelta(seconds=300)
    retired = _status(complete=False, fresh_until=None)
    assert store._publish_expected(retired, soon)
    assert not store._publish_expected(retired, late), "a long outage"
    assert store._publish_expected(_status(), soon), "lapsed seconds ago"
    assert not store._publish_expected(_status(), late)
    assert not store._publish_expected(_status(usable=True), soon)
    assert not store._publish_expected(None, soon), "no state row"


class _FakeTime:
    """A clock the wait's pauses and slow reads advance; no real time passes."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, read_s: float = 0.0) -> None:
        self.now = 1000.0
        self.pauses = 0
        self._read_s = read_s
        real_read = store.read_status

        async def read(*args: object, **kwargs: object) -> object:
            self.now += self._read_s
            return await real_read(*args, **kwargs)  # type: ignore[arg-type]

        async def pause(seconds: float) -> None:
            self.pauses += 1
            self.now += seconds

        monkeypatch.setattr(store, "_clock", lambda: self.now)
        monkeypatch.setattr(store, "_pause", pause)
        monkeypatch.setattr(store, "read_status", read)


async def test_the_wait_ends_by_elapsed_time_when_reads_are_slow(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3011")
    await _publish(db_session, tenant.id, at=datetime.now(UTC) - timedelta(seconds=300))
    await store.retire_facts(db_session, tenant_id=tenant.id, now=datetime.now(UTC))
    clock = _FakeTime(monkeypatch, read_s=3.0)
    called: list[int] = []

    async def on_wait() -> None:
        called.append(1)

    with structlog.testing.capture_logs() as logs:
        waited = await store.wait_for_usable_facts(db_session, tenant_id=tenant.id, on_wait=on_wait)

    assert waited is not None and 20.0 <= waited < 24.0, "ends by the deadline, not 40 polls"
    assert clock.pauses < 10 and called == [1]
    [log] = [e for e in logs if e["event"] == "audience.facts_wait"]
    assert log["result"] == "gave_up" and log["waited_s"] == round(waited, 1)


async def test_a_spent_budget_means_no_wait_and_no_callback(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3012")
    await _publish(db_session, tenant.id, at=datetime.now(UTC) - timedelta(seconds=300))
    await store.retire_facts(db_session, tenant_id=tenant.id, now=datetime.now(UTC))
    clock = _FakeTime(monkeypatch)

    async def on_wait() -> None:
        raise AssertionError("no wait, no callback")

    assert (
        await store.wait_for_usable_facts(
            db_session, tenant_id=tenant.id, budget_s=0, on_wait=on_wait
        )
        is None
    )
    waited = await store.wait_for_usable_facts(db_session, tenant_id=tenant.id, budget_s=1.0)
    assert waited is not None and waited <= 1.0 and clock.pauses == 2


@pytest.mark.parametrize("failure", ["slow", "error"])
async def test_a_slow_or_failing_callback_never_holds_the_wait(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="3013")
    await _publish(db_session, tenant.id, at=datetime.now(UTC) - timedelta(seconds=300))
    await store.retire_facts(db_session, tenant_id=tenant.id, now=datetime.now(UTC))
    clock = _FakeTime(monkeypatch)
    monkeypatch.setattr(store, "FACTS_WAIT_CALLBACK_S", 0.01)

    async def on_wait() -> None:
        if failure == "slow":
            await asyncio.sleep(5)
        raise RuntimeError("typing failed")

    waited = await store.wait_for_usable_facts(
        db_session, tenant_id=tenant.id, budget_s=1.0, on_wait=on_wait
    )

    assert waited is not None and clock.pauses == 2, "the wait went on"
