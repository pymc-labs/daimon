"""One row per call: what is stored, what a deletion leaves, and what is counted later."""

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core._models import Account, CompanyDataCall, CompanyDataChange, Tenant
from daimon.core.stores import company_data_calls as store
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy import delete, select

NOW = datetime(2026, 6, 1, tzinfo=UTC)


@pytest.fixture
async def person(db_session):
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    return tenant.id, account.id


def _call(person, **values):
    call = store.Call(
        id=uuid.uuid4(),
        at=NOW,
        tenant_id=person[0],
        account_id=person[1],
        agent_id=None,
        server="company",
        tool="summary",
        place="room",
        entry="chat",
        routine_id=None,
        platform="discord",
        outcome="answered",
        reason=None,
        sitting_id=None,
        ms=120,
        server_ms=90,
    )
    return replace(call, **values)


async def _rows(db):
    db.expire_all()
    return list(await db.scalars(select(CompanyDataCall).order_by(CompanyDataCall.at)))


async def test_a_batch_is_stored_once_however_often_it_is_sent(db_session, person):
    calls = [_call(person), _call(person, at=NOW + timedelta(seconds=1), reason="access")]
    for _ in range(2):
        await store.add_calls(db_session, calls)
    stored = await _rows(db_session)
    assert [{n: getattr(row, n) for n in store.Call.__slots__} for row in stored] == [
        {n: getattr(call, n) for n in store.Call.__slots__} for call in calls
    ]


async def test_a_deleted_person_or_workspace_does_not_lose_the_rest_of_a_batch(db_session, person):
    calls = [_call(person), _call(person, account_id=uuid.uuid4()), _call((uuid.uuid4(), None))]
    await store.add_calls(db_session, calls)
    assert {row.id: row.account_id for row in await _rows(db_session)} == {
        calls[0].id: person[1],
        calls[1].id: None,
    }


async def test_deleting_the_person_clears_who_and_the_workspace_takes_the_rows(db_session, person):
    await store.add_calls(db_session, [_call(person)])
    await db_session.execute(delete(Account).where(Account.id == person[1]))
    assert [row.account_id for row in await _rows(db_session)] == [None]
    await db_session.execute(delete(Tenant).where(Tenant.id == person[0]))
    assert await _rows(db_session) == []


async def test_old_calls_go_in_batches_and_recent_ones_stay(db_session, person):
    old = [_call(person, at=NOW - timedelta(days=91)) for _ in range(3)]
    await store.add_calls(db_session, [*old, _call(person)])
    before = NOW - timedelta(days=90)
    gone = [await store.prune_calls(db_session, before=before, limit=2) for _ in range(3)]
    assert gone == [2, 1, 0]
    assert [row.at for row in await _rows(db_session)] == [NOW]


def _change(person, change_id, claimed, *, status="changed", started=True, settled=True):
    return CompanyDataChange(
        id=change_id,
        code="c" * 32,
        tenant_id=person[0],
        account_id=person[1],
        platform_user_id="u1",
        agent_id=uuid.uuid4(),
        conversation="chat-1",
        server="company",
        registration="digest",
        tool="edit",
        kind="everyday",
        arguments="{}",
        match_hash="m",
        change="Edit a page.",
        generation=0,
        status=status,
        created_at=claimed,
        expires_at=claimed + timedelta(hours=1),
        claimed_at=None if status == "waiting" else claimed,
        claim_id=None if status == "waiting" else uuid.uuid4(),
        dispatch_started_at=claimed + timedelta(seconds=1) if started else None,
        finished_at=claimed + timedelta(seconds=2) if settled else None,
    )


@pytest.mark.parametrize(("days", "left"), [(1, 0), (0, 1), (90, 1)])
async def test_a_removed_change_does_not_come_back(db_session, person, days, left):
    """Each later sweep sees the change again. 0 days keeps every call."""
    now = datetime.now(UTC)
    db_session.add(_change(person, uuid.uuid4(), now - timedelta(hours=30)))
    await db_session.flush()
    await store.add_confirmed_changes(db_session, keep_days=0)
    assert len(await _rows(db_session)) == 1
    if days:
        await store.prune_calls(db_session, before=now - timedelta(days=days))
    await store.add_confirmed_changes(db_session, keep_days=days)
    assert len(await _rows(db_session)) == left


@pytest.mark.parametrize(
    ("status", "started", "minutes", "expected"),
    [
        ("changed", True, 0, ("answered", None)),
        ("unchanged", True, 0, ("answered", "unchanged")),
        ("partial", True, 0, ("tool_error", "partial")),
        ("refused", True, 0, ("tool_error", "refused")),
        ("not_sent", False, 0, ("failed", "not_sent")),
        ("unknown", True, 0, ("unknown", "unknown")),
        ("claimed", True, 1, None),
        ("claimed", True, 11, ("unknown", "unknown")),
        ("claimed", False, 11, ("failed", "not_sent")),
        ("waiting", False, 11, None),
    ],
)
async def test_a_confirmed_change_counts_once_under_its_own_id(
    db_session, person, status, started, minutes, expected
):
    """Also one whose process stopped while it was being sent."""
    claimed = datetime.now(UTC) - timedelta(minutes=minutes, seconds=2)
    settled = status not in ("claimed", "waiting")
    change_id = uuid.uuid4()
    db_session.add(
        _change(person, change_id, claimed, status=status, started=started, settled=settled)
    )
    await db_session.flush()
    for _ in range(2):
        await store.add_confirmed_changes(db_session, keep_days=90)
    rows = await _rows(db_session)
    if expected is None:
        assert rows == []
        return
    (row,) = rows
    assert (row.id, row.outcome, row.reason) == (change_id, *expected)
    assert (row.place, row.entry, row.account_id) == ("app", "coding_tool", person[1])
    assert row.ms == (2000 if settled else None)
