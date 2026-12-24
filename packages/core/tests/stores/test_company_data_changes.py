"""One row per change: one confirmation, at most one start, and a state read from its times."""

import asyncio
import uuid
from dataclasses import replace
from datetime import timedelta

import pytest
from daimon.core._models import CompanyDataChange, CompanyDataSwitch
from daimon.core.door_arguments import prepare_arguments
from daimon.core.stores import company_data_changes as store
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker


@pytest.fixture
async def session_factory(db_nullpool_engine, db_clean):
    return async_sessionmaker(db_nullpool_engine, expire_on_commit=False)


@pytest.fixture
async def person(session_factory):
    async with session_factory.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
        await store.set_switch(db, enabled=True)
    return tenant.id, account.id


def _change(person, words="hello", **values):
    exact = prepare_arguments("company", "edit", f'{{"title":"{words}"}}'.encode())
    tenant_id, account_id = person
    prepared = store.Prepared(
        id=uuid.uuid4(),
        tenant_id=tenant_id,
        account_id=account_id,
        platform_user_id="u1",
        agent_id=uuid.UUID(int=7),
        conversation="chat-1",
        server="company",
        registration="digest",
        tool="edit",
        kind="everyday",
        arguments=exact.ordered,
        match_hash=exact.match_hash,
        change=f"Edit a page. Title: [{words}].",
        details=None,
    )
    return replace(prepared, **values), exact


async def _store(factory, person, words="hello", **values):
    async with factory.begin() as db:
        return await store.store(db, _change(person, words, **values)[0])


async def _claim(factory, change):
    async with factory.begin() as db:
        return await store.claim(db, change)


async def _start(factory, change, claim):
    async with factory.begin() as db:
        return await store.start_dispatch(db, change.id, claim)


async def _settle(factory, change, claim, state, **words):
    async with factory.begin() as db:
        return await store.settle(db, change.id, claim, state, **words)


async def _read(factory, change):
    async with factory() as db:
        return await store.find(
            db, code=change.code, platform_user_id="u1", accounts=[change.account_id]
        )


async def _age(factory, change, **ago):
    """Move times back, as if that long had passed."""
    async with factory.begin() as db:
        await db.execute(
            update(CompanyDataChange)
            .where(CompanyDataChange.id == change.id)
            .values({k: func.pg_catalog.clock_timestamp() - v for k, v in ago.items()})
        )


async def test_two_equal_prepares_make_one_row(session_factory, person):
    async def prepare():
        async with session_factory.begin() as db:
            change, exact = _change(person)
            return await store.earlier_same(db, change, exact) or await store.store(db, change)

    first, second = await asyncio.gather(prepare(), prepare())
    assert first.id == second.id and first.expires_at == second.expires_at
    with pytest.raises(IntegrityError):
        await _store(session_factory, person)


async def test_the_same_change_elsewhere_waits_on_its_own(session_factory, person):
    await _store(session_factory, person)
    async with session_factory.begin() as db:
        change, exact = _change(person, conversation="chat-2")
        assert await store.earlier_same(db, change, exact) is None
        await store.store(db, change)


async def test_only_one_of_five_confirmations_gets_the_claim(session_factory, person):
    change = await _store(session_factory, person)
    claims = await asyncio.gather(*(_claim(session_factory, change) for _ in range(5)))
    (mine,) = [claim for claim in claims if claim]
    assert not await _start(session_factory, change, uuid.uuid4())
    assert await _start(session_factory, change, mine)
    assert not await _start(session_factory, change, mine)


async def test_an_expired_claim_cannot_start(session_factory, person):
    change = await _store(session_factory, person)
    mine = await _claim(session_factory, change)
    assert (await _read(session_factory, change)).state == "running"
    await _age(session_factory, change, claimed_at=store.START_WITHIN)
    assert (await _read(session_factory, change)).state == "not_sent"
    assert not await _start(session_factory, change, mine)


async def test_a_change_that_expired_cannot_be_claimed(session_factory, person):
    change = await _store(session_factory, person)
    await _age(session_factory, change, expires_at=timedelta(0))
    assert (await _read(session_factory, change)).state == "expired"
    assert await _claim(session_factory, change) is None
    await _store(session_factory, person)


async def test_a_started_change_is_unknown_only_after_the_longest_send(session_factory, person):
    change = await _store(session_factory, person)
    mine = await _claim(session_factory, change)
    assert await _start(session_factory, change, mine)
    await _age(session_factory, change, dispatch_started_at=timedelta(seconds=140))
    assert (await _read(session_factory, change)).state == "running"
    await _age(session_factory, change, dispatch_started_at=store.UNKNOWN_AFTER)
    assert (await _read(session_factory, change)).state == "unknown"
    assert not await _settle(session_factory, change, uuid.uuid4(), "changed")
    assert await _settle(session_factory, change, mine, "changed", result="Done.")
    late = await _read(session_factory, change)
    assert (late.state, late.result) == ("changed", "Done.")
    assert not await _settle(session_factory, change, mine, "refused")


async def test_off_voids_what_waits_for_good_and_stops_a_claimed_change(session_factory, person):
    waits = await _store(session_factory, person)
    claimed = await _store(session_factory, person, "other")
    sent = await _store(session_factory, person, "sent")
    mine, live = await _claim(session_factory, claimed), await _claim(session_factory, sent)
    assert await _start(session_factory, sent, live)
    async with session_factory.begin() as db:
        assert not (await store.set_switch(db, enabled=False)).enabled
    with pytest.raises(store.SwitchedOff):
        await _store(session_factory, person, "new")
    with pytest.raises(store.SwitchedOff):
        await _claim(session_factory, waits)
    with pytest.raises(store.SwitchedOff):
        await _start(session_factory, claimed, mine)
    async with session_factory.begin() as db:
        await store.set_switch(db, enabled=True)
    assert (await _read(session_factory, waits)).state == "expired"
    assert await _claim(session_factory, waits) is None
    assert not await _start(session_factory, claimed, mine)
    assert await _settle(session_factory, sent, live, "changed")
    await _store(session_factory, person)


async def test_the_switch_starts_off(session_factory):
    async with session_factory() as db:
        assert await store.read_switch(db) == store.Switch(False, 0)


async def test_limits_hold_across_workspaces(session_factory, person, monkeypatch):
    monkeypatch.setattr(store, "MAX_WAITING", 2)
    monkeypatch.setitem(store.PER_HOUR, "everyday", 1)
    async with session_factory.begin() as db:
        tenant = await make_tenant(db)
        other = tenant.id, (await make_account(db, tenant=tenant)).id
    first = await _store(session_factory, person)
    second = await _store(session_factory, other)
    with pytest.raises(store.TooMany):
        await _store(session_factory, person, "third")
    assert await _claim(session_factory, first)
    assert await _claim(session_factory, first) is None, "a second press is not a new confirmation"
    with pytest.raises(store.TooMany):
        await _claim(session_factory, second)
    for kind in ("sensitive", "file"):
        assert await _claim(
            session_factory, await _store(session_factory, person, kind, kind=kind)
        ), "each kind has its own hourly limit"


async def test_only_the_person_finds_it_by_its_code(session_factory, person):
    change = await _store(session_factory, person)
    async with session_factory() as db:
        for who, accounts in (("u2", [person[1]]), ("u1", [uuid.uuid4()])):
            assert (
                await store.find(db, code=change.code, platform_user_id=who, accounts=accounts)
                is None
            )
        waiting = await store.waiting_in(db, conversation="chat-1", account_id=person[1])
    assert [row.id for row in waiting] == [change.id]


async def test_values_go_after_a_day_and_the_row_after_a_month(session_factory, person):
    day, other, month = [await _store(session_factory, person, w) for w in ("a", "b", "c")]
    late = await _store(session_factory, person, "late")
    claim = await _claim(session_factory, late)
    assert await _start(session_factory, late, claim)
    for change, ago in ((day, store.REPEATS), (other, store.REPEATS), (month, store.KEPT)):
        await _age(session_factory, change, expires_at=ago + timedelta(minutes=1))
    # A new change marks the old ones expired; that must not start their day again.
    live = await _store(session_factory, person, "e")
    await _age(session_factory, late, dispatch_started_at=store.REPEATS + store.UNKNOWN_AFTER)
    async with session_factory.begin() as db:
        await store.sweep(db)
    assert await _settle(session_factory, late, claim, "changed", result="Done.", data="value")
    await _age(session_factory, late, finished_at=store.REPEATS + timedelta(minutes=1))
    async with session_factory.begin() as db:
        await store.sweep(db)
    async with session_factory() as db:
        rows = {r.id: r for r in await db.scalars(select(CompanyDataChange))}
    assert set(rows) == {day.id, other.id, live.id, late.id}
    for kept in (day, other):
        row = rows[kept.id]
        assert (row.arguments, row.change, row.tool) == ("", "", "edit")
    assert rows[live.id].arguments == live.arguments
    assert (rows[late.id].arguments, rows[late.id].result, rows[late.id].data) == ("", None, None)


async def test_a_lost_switch_row_voids_what_waits(session_factory, person):
    change = await _store(session_factory, person)
    async with session_factory.begin() as db:
        await db.execute(delete(CompanyDataSwitch))
    assert (await _read(session_factory, change)).state == "expired"


async def test_erasure_counts_and_deletes_only_the_account(session_factory, person):
    await _store(session_factory, person)
    async with session_factory.begin() as db:
        assert await store.count_changes_for_account(db, account_id=person[1]) == 1
        assert await store.delete_changes_for_account(db, account_id=uuid.uuid4()) == 0
        assert await store.delete_changes_for_account(db, account_id=person[1]) == 1
