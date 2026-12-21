from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from daimon.core import tenant_retirement
from daimon.core._models import ErasureWork, Tenant
from daimon.core.erasure_wire import Op, erasure_body, erasure_request_id
from daimon.core.errors import StoreError
from daimon.core.purge import purge_account
from daimon.core.stores import accounts, erasure_work, tenants
from daimon.core.stores import identity as identity_store
from daimon.core.stores.erasure_work import ErasureWorkRow
from daimon.testing.factories import (
    make_account,
    make_erasure_receiver,
    make_platform_principal,
    make_tenant,
)
from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import event, insert, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from ..conftest import wait_for_origin_lock

ACCOUNT = UUID(int=1)
OTHER_ACCOUNT = UUID(int=2)
HOME = UUID("10000000-0000-0000-0000-000000000001")
RECEIVER_TENANT = UUID("20000000-0000-0000-0000-000000000001")
REQUEST = UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
ROUTE = {
    "workspace": "discord:1",
    "server": "records",
    "issuer": "daimon",
    "origin": "https://records.example:443",
}
OTHER_ROUTE = {**ROUTE, "server": "records-other"}
PREVIEW = b'{"v":1,"op":"preview","erased":false,"counts":{"records":3}}'
ERASE = b'{"v":1,"op":"erase","erased":true,"counts":{"records":0}}'
INVALID = b'{"v":1,"op":"preview","erased":true,"counts":{}}'
OPERATOR = 'operator "one"'
IDENTITY_ERROR = r"^Erasure work identity does not match\.$"
TABLE = ErasureWork.__table__


@pytest.fixture
def sessions(db_clean: None, db_committing_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(db_committing_engine, expire_on_commit=False)


async def _home(session: AsyncSession) -> None:
    tenant = await make_tenant(session, id=HOME, workspace_id="1")
    await make_account(session, id=ACCOUNT, tenant=tenant)
    await make_account(session, id=OTHER_ACCOUNT, tenant=tenant)


def _work(
    *, account_id: UUID = ACCOUNT, route: dict[str, str] = ROUTE, op: Op = "preview"
) -> ErasureWorkRow:
    return ErasureWorkRow(
        request_id=erasure_request_id(account_id=account_id, **route),
        account_id=account_id,
        **route,
        op=op,
    )


async def _seed(session: AsyncSession, work: ErasureWorkRow, **overrides: object) -> None:
    await session.execute(insert(TABLE).values({**vars(work), **overrides}))


async def _stored(session: AsyncSession, request_id: UUID = REQUEST):
    return (
        (await session.execute(select(TABLE).where(TABLE.c.request_id == request_id)))
        .mappings()
        .one_or_none()
    )


async def _ordered_writers[First, Second](
    sessions: async_sessionmaker[AsyncSession],
    first: Callable[[AsyncSession], Awaitable[First]],
    second: Callable[[AsyncSession], Awaitable[Second]],
    *,
    commit_first: bool,
) -> tuple[First, Second]:
    release = asyncio.Event()
    started = asyncio.Event()
    first_written = asyncio.Event()
    pids: dict[str, int] = {}

    async def write_first() -> First:
        async with sessions() as session:
            pids["first"] = await session.scalar(text("SELECT pg_backend_pid()"))
            outcome = await first(session)
            first_written.set()
            await release.wait()
            if commit_first:
                await session.commit()
            else:
                await session.rollback()
            return outcome

    async def write_second() -> Second:
        async with sessions.begin() as session:
            pids["second"] = await session.scalar(text("SELECT pg_backend_pid()"))
            started.set()
            return await second(session)

    async with asyncio.timeout(4), asyncio.TaskGroup() as writers:
        first_task = writers.create_task(write_first())
        await first_written.wait()
        second_task = writers.create_task(write_second())
        await started.wait()
        assert pids["first"] != pids["second"], "writers must own independent connections"
        await wait_for_origin_lock(sessions, blocker=pids["first"], waiter=pids["second"])
        release.set()
    return first_task.result(), second_task.result()


async def test_capture_is_stable_across_sessions(sessions):
    async with sessions.begin() as session:
        await _home(session)
        expected = ErasureWorkRow(REQUEST, ACCOUNT, **ROUTE, op="preview")
        first = await erasure_work.ensure_work(session, account_id=ACCOUNT, **ROUTE)
        assert first == expected, "capture must preserve the fixed request and exact route"
        assert await erasure_work.ensure_work(session, account_id=ACCOUNT, **ROUTE) == expected

    async with sessions.begin() as session:
        assert await erasure_work.ensure_work(session, account_id=ACCOUNT, **ROUTE) == expected
        rows = (await session.execute(select(TABLE))).mappings().all()
        assert rows == [{**vars(expected), "acknowledged_by": None, "acknowledged_at": None}]

        for component, value in {
            "workspace": "chat:workspace-2",
            "server": "records-other",
            "issuer": "example-issuer",
            "origin": "https://other.example:443",
            "account_id": OTHER_ACCOUNT,
        }.items():
            identity = {**ROUTE, "account_id": ACCOUNT, component: value}
            assert await erasure_work.ensure_work(session, **identity) == ErasureWorkRow(
                erasure_request_id(**identity), **identity, op="preview"
            )
        assert len(set(await session.scalars(select(ErasureWork.request_id)))) == 6

        await session.execute(update(TABLE).where(TABLE.c.request_id == REQUEST).values(op="erase"))
        assert await erasure_work.ensure_work(session, account_id=ACCOUNT, **ROUTE) == replace(
            expected, op="erase"
        ), "recovering existing work must keep its operation"


@pytest.mark.parametrize("commit_first", [True, False], ids=["commit", "rollback"])
async def test_concurrent_capture_returns_one_durable_request(sessions, commit_first):
    async with sessions.begin() as session:
        await _home(session)

    async def capture(session):
        return await erasure_work.ensure_work(session, account_id=ACCOUNT, **ROUTE)

    first, second = await _ordered_writers(sessions, capture, capture, commit_first=commit_first)
    assert first == second == _work(), "the second writer recovers or inserts the same request"
    async with sessions() as session:
        assert tuple(await session.scalars(select(ErasureWork.request_id))) == (REQUEST,)


@pytest.mark.parametrize(
    "overrides",
    [
        {"issuer": "other-issuer"},
        {"account_id": OTHER_ACCOUNT},
        {"origin": "https://other.example:443"},
        {
            "account_id": None,
            "acknowledged_by": '["db-user", "operator"]',
            "acknowledged_at": datetime(2026, 1, 1, tzinfo=UTC),
        },
    ],
    ids=["issuer", "account", "origin", "acknowledged"],
)
async def test_conflicting_identity_aborts_capture(sessions, overrides):
    async with sessions.begin() as session:
        await _home(session)
        await _seed(session, _work(), **overrides)
        before = await _stored(session)

    with pytest.raises(StoreError, match=IDENTITY_ERROR):
        async with sessions.begin() as session:
            await make_tenant(session, id=RECEIVER_TENANT, workspace_id="rollback")
            await erasure_work.ensure_work(session, account_id=ACCOUNT, **ROUTE)

    async with sessions() as session:
        assert await session.get(Tenant, RECEIVER_TENANT) is None, "the whole capture rolls back"
        assert await _stored(session) == before, "the existing row must never be replaced"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        (field, value)
        for field in ("workspace", "server", "issuer", "origin")
        for value in ("", " untrimmed")
    ]
    + [("issuer", "different-issuer")],
)
async def test_malformed_stored_identity_is_refused(sessions, field, value):
    good = _work(account_id=OTHER_ACCOUNT, route=OTHER_ROUTE)
    corrupt = replace(_work(), **{field: value})
    async with sessions.begin() as session:
        await _home(session)
        await _seed(session, _work())
        await _seed(session, good)
        await session.execute(
            update(TABLE).where(TABLE.c.request_id == REQUEST).values({field: value})
        )
        before = await _stored(session)
        with pytest.raises(StoreError, match=IDENTITY_ERROR):
            await erasure_work.ensure_work(session, account_id=ACCOUNT, **ROUTE)
        with pytest.raises(StoreError, match=IDENTITY_ERROR):
            await erasure_work.for_account(session, account_id=ACCOUNT)
        assert await erasure_work.get_pending(session, request_id=REQUEST) == "live"
        assert await accounts.delete_account(session, account_id=ACCOUNT) == 1
        assert await accounts.delete_account(session, account_id=OTHER_ACCOUNT) == 1

    async with sessions.begin() as session:
        assert await erasure_work.pending_ids(session) == tuple(sorted((REQUEST, good.request_id)))
        assert await erasure_work.get_pending(session, request_id=good.request_id) == good
        with pytest.raises(StoreError, match=IDENTITY_ERROR):
            await erasure_work.get_pending(session, request_id=REQUEST)
        with pytest.raises(ValueError, match=r"^Invalid erasure answer\.$"):
            await erasure_work.apply_answer(session, work=corrupt, body=INVALID)
        with pytest.raises(StoreError, match=IDENTITY_ERROR):
            await erasure_work.apply_answer(session, work=corrupt, body=PREVIEW)
        assert await erasure_work.apply_answer(session, work=_work(), body=PREVIEW) is False
        with pytest.raises(StoreError, match=IDENTITY_ERROR):
            await erasure_work.acknowledge(session, work=_work(), local_user=OPERATOR)
        assert await _stored(session) == before, "refusing malformed work must not alter it"
        if value in ("", " untrimmed"):
            with pytest.raises(ValueError, match=r"^Invalid erasure identity\.$"):
                await erasure_work.ensure_work(
                    session, account_id=ACCOUNT, **{**ROUTE, field: value}
                )


async def test_relationship_waits_for_account_deletion(sessions):
    work = _work()
    async with sessions.begin() as session:
        tenant = await make_tenant(session, id=HOME, workspace_id="1")
        account = await make_account(session, id=ACCOUNT, tenant=tenant)
        principal = await make_platform_principal(
            session, platform=tenant.platform, external_id="101", tenant=tenant, account=account
        )
        await _seed(session, work)

    async def assert_live(session):
        assert await erasure_work.for_account(session, account_id=ACCOUNT) == (work,)
        assert await erasure_work.pending_ids(session) == (), "a live account must not be queued"
        assert await erasure_work.get_pending(session, request_id=REQUEST) == "live"
        assert await erasure_work.acknowledge(session, work=work, local_user=OPERATOR) == "live"
        assert await erasure_work.apply_answer(session, work=work, body=PREVIEW) is False

    async with sessions.begin() as session:
        await assert_live(session)
        assert (
            await identity_store.delete_for_principal(
                session, principal_id=principal.id, kind="platform"
            )
            == 1
        )
        await assert_live(session)

    async with sessions() as deleting:
        assert await accounts.delete_account(deleting, account_id=ACCOUNT) == 1
        async with sessions() as observer:
            assert await erasure_work.get_pending(observer, request_id=REQUEST) == "live"
        await deleting.rollback()

    async with sessions.begin() as session:
        await assert_live(session)
        assert await accounts.delete_account(session, account_id=ACCOUNT) == 1

    async with sessions.begin() as session:
        assert await erasure_work.pending_ids(session) == (REQUEST,)
        assert await erasure_work.get_pending(session, request_id=REQUEST) == work
        with pytest.raises(
            StoreError, match=r"^Cannot create erasure work for an absent account\.$"
        ):
            await erasure_work.ensure_work(session, account_id=ACCOUNT, **OTHER_ROUTE)
        assert tuple(await session.scalars(select(ErasureWork.request_id))) == (REQUEST,)


async def test_capture_and_deletion_roll_back_together(sessions):
    earlier = _work()
    later = _work(route=OTHER_ROUTE)
    async with sessions.begin() as session:
        await _home(session)
        await _seed(session, earlier)

    async def remove(session):
        assert await erasure_work.ensure_work(session, account_id=ACCOUNT, **OTHER_ROUTE) == later
        assert await accounts.delete_account(session, account_id=ACCOUNT) == 1

    with pytest.raises(RuntimeError, match="abort capture"):
        async with sessions.begin() as session:
            await remove(session)
            raise RuntimeError("abort capture")

    async with sessions.begin() as session:
        assert await accounts.account_exists(session, account_id=ACCOUNT)
        assert await erasure_work.for_account(session, account_id=ACCOUNT) == (earlier,)
        assert await _stored(session, later.request_id) is None
        assert await erasure_work.pending_ids(session) == ()
        await remove(session)

    async with sessions() as session:
        assert not await accounts.account_exists(session, account_id=ACCOUNT)
        assert await erasure_work.pending_ids(session) == tuple(sorted((REQUEST, later.request_id)))


async def test_preview_progress_survives_restart(sessions):
    other = _work(route=OTHER_ROUTE)
    async with sessions.begin() as session:
        await _seed(session, _work())
        await _seed(session, other)

    async with sessions() as session:
        initial = await erasure_work.get_pending(session, request_id=REQUEST)
        assert initial == _work(), "work is still preview when no answer is applied"
        with pytest.raises(ValueError, match=r"^Invalid erasure answer\.$"):
            await erasure_work.apply_answer(session, work=initial, body=INVALID)
        assert await erasure_work.get_pending(session, request_id=REQUEST) == initial
        assert await erasure_work.apply_answer(session, work=initial, body=PREVIEW) is True
        await session.rollback()

    async with sessions.begin() as session:
        assert await erasure_work.get_pending(session, request_id=REQUEST) == initial
        assert await erasure_work.apply_answer(session, work=initial, body=PREVIEW) is True

    async with sessions() as session:
        resumed = await erasure_work.get_pending(session, request_id=REQUEST)
        assert resumed == ErasureWorkRow(REQUEST, ACCOUNT, **ROUTE, op="erase")
        assert await erasure_work.apply_answer(session, work=initial, body=PREVIEW) is False
        route = {key: getattr(resumed, key) for key in ROUTE}
        assert erasure_body(resumed.op, account_id=resumed.account_id, **route) == erasure_body(
            "erase", account_id=ACCOUNT, **ROUTE
        )
        with pytest.raises(ValueError, match=r"^Invalid erasure answer\.$"):
            await erasure_work.apply_answer(session, work=resumed, body=PREVIEW)
        assert await erasure_work.get_pending(session, request_id=REQUEST) == resumed
        assert await erasure_work.apply_answer(session, work=resumed, body=ERASE) is True
        await session.rollback()

    async with sessions.begin() as session:
        assert await erasure_work.get_pending(session, request_id=REQUEST) == resumed
        assert await erasure_work.apply_answer(session, work=resumed, body=ERASE) is True

    async with sessions() as session:
        assert await erasure_work.get_pending(session, request_id=REQUEST) == "missing"
        assert await erasure_work.apply_answer(session, work=resumed, body=ERASE) is False
        assert await erasure_work.pending_ids(session) == (other.request_id,)
        assert await erasure_work.get_pending(session, request_id=other.request_id) == other


async def test_work_survives_tenant_removal(sessions):
    work = ErasureWorkRow(REQUEST, ACCOUNT, **ROUTE, op="preview")
    other = _work(account_id=OTHER_ACCOUNT, route=OTHER_ROUTE)
    async with sessions.begin() as session:
        home_tenant = await make_tenant(session, id=HOME, workspace_id="home")
        receiver_tenant = await make_tenant(session, id=RECEIVER_TENANT, workspace_id="1")
        account = await make_account(session, id=ACCOUNT, tenant=home_tenant)
        await make_account(session, id=OTHER_ACCOUNT, tenant=home_tenant)
        await make_platform_principal(
            session,
            tenant=receiver_tenant,
            account=account,
            platform=receiver_tenant.platform,
            external_id="user-1",
        )
        await _seed(session, other)
        assert await accounts.delete_account(session, account_id=OTHER_ACCOUNT) == 1

    assert await tenant_retirement.retire(
        sessions, tenant_id=RECEIVER_TENANT, doors=(make_erasure_receiver(),)
    )
    async with sessions.begin() as session:
        await tenants.delete_tenant(session, tenant_id=RECEIVER_TENANT, doors=())
    async with sessions.begin() as session:
        assert await erasure_work.get_pending(session, request_id=REQUEST) == "live"
        assert await erasure_work.for_account(session, account_id=ACCOUNT) == (work,)
        assert await erasure_work.pending_ids(session) == (other.request_id,)
        assert await erasure_work.get_pending(session, request_id=other.request_id) == other
        assert await accounts.account_exists(session, account_id=ACCOUNT)
    await purge_account(sm=sessions, account_id=ACCOUNT, doors=(), confirmation=None)
    async with sessions.begin() as session:
        assert await erasure_work.pending_ids(session) == tuple(sorted((REQUEST, other.request_id)))
        assert await erasure_work.get_pending(session, request_id=REQUEST) == work


async def test_work_survives_direct_tenant_deletion_and_recreation(sessions):
    work = ErasureWorkRow(REQUEST, ACCOUNT, **ROUTE, op="preview")
    async with sessions.begin() as session:
        tenant = await make_tenant(session, id=RECEIVER_TENANT, workspace_id="1")
        await make_account(session, id=ACCOUNT, tenant=tenant)

    async with sessions.begin() as session:
        await tenants.delete_tenant(
            session, tenant_id=RECEIVER_TENANT, doors=(make_erasure_receiver(),)
        )

    async with sessions.begin() as session:
        assert not await accounts.account_exists(session, account_id=ACCOUNT)
        assert await erasure_work.get_pending(session, request_id=REQUEST) == work

        replacement = await make_tenant(session, id=RECEIVER_TENANT, workspace_id="1")
        await make_account(session, id=OTHER_ACCOUNT, tenant=replacement)
        assert await erasure_work.get_pending(session, request_id=REQUEST) == work


@pytest.mark.parametrize("op", ["preview", "erase"])
@pytest.mark.parametrize("tenant_first", [True, False], ids=["tenant-first", "closure-first"])
async def test_acknowledgement_survives_tenant_deletion(sessions, op, tenant_first):
    work = _work(op=op)
    tenant_id = HOME
    async with sessions.begin() as session:
        await make_tenant(session, id=tenant_id, workspace_id="1")
        await _seed(session, work)
    if tenant_first:
        async with sessions.begin() as session:
            await tenants.delete_tenant(session, tenant_id=tenant_id, doors=())

    async with sessions.begin() as session:
        database_user, before = (
            await session.execute(text("SELECT SESSION_USER::text, clock_timestamp()"))
        ).one()
        assert await erasure_work.acknowledge(session, work=work, local_user=OPERATOR) == "recorded"
        after = await session.scalar(text("SELECT clock_timestamp()"))
    if not tenant_first:
        async with sessions.begin() as session:
            await tenants.delete_tenant(session, tenant_id=tenant_id, doors=())

    async with sessions.begin() as session:
        audit = (await session.execute(select(TABLE))).mappings().one()
        assert audit["account_id"] is None, "closure must clear the account ID"
        assert json.loads(audit["acknowledged_by"]) == [database_user, OPERATOR]
        assert audit["acknowledged_at"].utcoffset() is not None
        assert before <= audit["acknowledged_at"] <= after
        assert {k: audit[k] for k in ("request_id", *ROUTE, "op")} == {
            "request_id": REQUEST,
            **ROUTE,
            "op": op,
        }
        assert await erasure_work.pending_ids(session) == ()
        assert await erasure_work.for_account(session, account_id=ACCOUNT) == ()
        assert await erasure_work.get_pending(session, request_id=REQUEST) == "acknowledged"
        assert (
            await erasure_work.acknowledge(session, work=work, local_user="other") == "acknowledged"
        )
        answer = PREVIEW if op == "preview" else ERASE
        assert await erasure_work.apply_answer(session, work=work, body=answer) is False
        assert await _stored(session) == audit, "late replies and repeated closures keep the audit"


async def test_acknowledgement_refuses_an_outdated_display(sessions):
    work = _work(op="erase")
    async with sessions.begin() as session:
        await _seed(session, work)
        for snapshot, expected in (
            (replace(work, request_id=UUID(int=12)), "missing"),
            (replace(work, op="preview"), "changed"),
            (replace(work, origin="https://other.example:443"), "changed"),
        ):
            assert (
                await erasure_work.acknowledge(session, work=snapshot, local_user=OPERATOR)
                == expected
            )
        assert await erasure_work.get_pending(session, request_id=REQUEST) == work


async def test_acknowledgement_requires_commit(sessions):
    work = _work()
    async with sessions.begin() as session:
        await _seed(session, work)
    async with sessions() as session:
        assert await erasure_work.acknowledge(session, work=work, local_user=OPERATOR) == "recorded"
        async with sessions() as reader:
            assert await erasure_work.get_pending(reader, request_id=REQUEST) == work
        await session.rollback()
    with pytest.raises(DBAPIError, match="division by zero"):
        async with sessions.begin() as session:
            assert (
                await erasure_work.acknowledge(session, work=work, local_user=OPERATOR)
                == "recorded"
            )
            await session.execute(text("SELECT 1 / 0"))

    async with sessions.begin() as session:
        assert await erasure_work.get_pending(session, request_id=REQUEST) == work
        assert await _stored(session) == {
            **vars(work),
            "acknowledged_by": None,
            "acknowledged_at": None,
        }
        assert await erasure_work.acknowledge(session, work=work, local_user=OPERATOR) == "recorded"
    async with sessions.begin() as session:
        assert (
            await erasure_work.acknowledge(session, work=work, local_user="retry") == "acknowledged"
        )


@pytest.mark.parametrize(
    ("first_writer", "second_writer", "commit_first", "expected", "audit_winner"),
    [
        ("erase", "ack", True, (True, "missing"), None),
        ("ack", "erase", True, ("recorded", False), "first"),
        ("erase", "ack", False, (True, "recorded"), "second"),
        ("ack", "erase", False, ("recorded", True), None),
        ("ack", "ack", True, ("recorded", "acknowledged"), "first"),
    ],
    ids=["erase-first", "ack-first", "erase-rollback", "ack-rollback", "two-acks"],
)
async def test_confirmation_and_acknowledgement_have_one_winner(
    sessions, first_writer, second_writer, commit_first, expected, audit_winner
):
    work = _work(op="erase")
    async with sessions.begin() as session:
        await _seed(session, work)
    saved = {}

    async def write(session, action, actor):
        if action == "erase":
            return await erasure_work.apply_answer(session, work=work, body=ERASE)
        outcome = await erasure_work.acknowledge(session, work=work, local_user=actor)
        if outcome == "recorded":
            saved[actor] = await _stored(session)
        return outcome

    assert (
        await _ordered_writers(
            sessions,
            lambda session: write(session, first_writer, "first"),
            lambda session: write(session, second_writer, "second"),
            commit_first=commit_first,
        )
        == expected
    )
    async with sessions() as session:
        final = await _stored(session)
        if audit_winner is None:
            assert final is None, "confirmed deletion leaves no row"
        else:
            assert final == saved[audit_winner], "the winning operator and time must survive"
            assert final["account_id"] is None
            assert json.loads(final["acknowledged_by"])[1] == audit_winner


@given(
    actions=st.lists(
        st.sampled_from(
            ["preview", "stale-preview", "erase", "stale-erase", "malformed", "ack", "lost"]
        ),
        max_size=12,
    )
)
async def test_reordered_answers_and_closures_never_reopen_work(db_engine, actions):
    """The oracle permits promotion once and keeps the first committed closure."""
    sessions = async_sessionmaker(db_engine, expire_on_commit=False)
    initial = _work(account_id=uuid4())
    promoted = replace(initial, op="erase")
    other = _work(account_id=initial.account_id, route=OTHER_ROUTE)
    async with sessions() as session:
        await _seed(session, initial)
        await _seed(session, other)
        expected = "preview"
        expected_reads = {
            "preview": initial,
            "erase": promoted,
            "missing": "missing",
            "acknowledged": "acknowledged",
        }
        audit = None
        promoted_once = False
        for action in actions:
            active = expected in ("preview", "erase")
            if action == "ack":
                displayed = promoted if expected == "erase" else initial
                result = await erasure_work.acknowledge(
                    session, work=displayed, local_user=OPERATOR
                )
                assert result == ("recorded" if active else expected)
                if active:
                    expected = "acknowledged"
                    audit = await _stored(session, initial.request_id)
                    assert audit["account_id"] is None
            elif action == "malformed":
                with pytest.raises(ValueError):
                    await erasure_work.apply_answer(session, work=initial, body=INVALID)
            elif action == "lost":
                async with session.begin_nested() as lost:
                    work, reply = (promoted, ERASE) if expected == "erase" else (initial, PREVIEW)
                    assert await erasure_work.apply_answer(session, work=work, body=reply) is active
                    await lost.rollback()
            elif action == "preview" or (action == "stale-preview" and expected != "preview"):
                accepts = expected == "preview"
                assert (
                    await erasure_work.apply_answer(session, work=initial, body=PREVIEW) is accepts
                )
                if accepts:
                    expected = "erase"
                    promoted_once = True
            elif promoted_once and (action == "erase" or (action == "stale-erase" and not active)):
                accepts = expected == "erase"
                assert (
                    await erasure_work.apply_answer(session, work=promoted, body=ERASE) is accepts
                )
                if accepts:
                    expected = "missing"

            observed = await erasure_work.get_pending(session, request_id=initial.request_id)
            assert observed == expected_reads[expected]
            if expected == "acknowledged":
                assert await _stored(session, initial.request_id) == audit
            assert await erasure_work.get_pending(session, request_id=other.request_id) == other
        await session.rollback()


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("empty", False),
        ("live_only", False),
        ("acknowledged", False),
        ("other_workspace", False),
        ("near_match", False),
        ("preview_only", True),
        ("erase_only", True),
        ("predicate", True),
    ],
)
async def test_workspace_pending_is_exact(sessions, db_committing_engine, case, expected):
    work = _work()
    async with sessions.begin() as writer:
        if case == "live_only":
            await _home(writer)
        if case not in ("empty",):
            if case in ("other_workspace", "near_match"):
                workspace = "discord:2" if case == "other_workspace" else "discord:11"
                work = _work(route={**ROUTE, "workspace": workspace})
            elif case == "erase_only":
                work = _work(op="erase")
            await _seed(writer, work)
            if case == "acknowledged":
                assert (
                    await erasure_work.acknowledge(writer, work=work, local_user=OPERATOR)
                    == "recorded"
                )

    statements: list[str] = []

    def record(conn, cursor, statement, params, context, executemany):
        statements.append(statement)

    event.listen(db_committing_engine.sync_engine, "before_cursor_execute", record)
    try:
        async with sessions() as reader:
            pending = await erasure_work.has_pending_for_workspace(reader, workspace="discord:1")
    finally:
        event.remove(db_committing_engine.sync_engine, "before_cursor_execute", record)
    assert pending is expected, (
        "only unacknowledged work for absent accounts in the exact workspace is pending"
    )
    assert len(statements) == 1, "the status read executes exactly one query"
    [sql] = statements
    for predicate in (
        "SELECT EXISTS",
        "account_id IS NOT NULL",
        "acknowledged_by IS NULL",
        "acknowledged_at IS NULL",
        "NOT (EXISTS",
        "accounts.id = erasure_work.account_id",
        "erasure_work.workspace = ",
    ):
        assert predicate in sql, f"the one EXISTS query includes {predicate}"
