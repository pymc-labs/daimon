"""Protected proof transactions against PostgreSQL with local authority doubles."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from daimon.core import door_execution as execution
from daimon.core import session_fence_retry
from daimon.core._models import WriteProof
from daimon.core.door_approval import Decision, run_id
from daimon.core.stores import access_policy, mux_erasure, mux_state
from daimon.core.stores import write_proofs as proofs
from daimon.core.stores.domain import ProofEvidence
from daimon.core.stores.tenants import get_tenant
from daimon.testing.db import build_test_engine
from daimon.testing.factories import make_platform_principal
from sqlalchemy import delete, event, text
from sqlalchemy.exc import NoResultFound, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import test_door_execution as reads
from .conftest import wait_for_origin_lock
from .factories.write_proofs import proof_evidence
from .test_door_execution import inspect_pool as inspect_pool
from .test_door_execution import running_execution as running_execution
from .write_proof_support import NOW, Case, at, compare, press


def _deadline(seconds=4):
    return asyncio.get_running_loop().time() + seconds


@pytest.fixture
async def live(running_execution, monkeypatch):
    async with running_execution(initial=NOW) as run:
        pin, _ = await reads._identify_read(run, execution)
        p = pin.execution
        data = proof_evidence(run.principal_id, provider_session=p.ma_session_id)
        data["source"].update(
            guild_id="1",
            parent_channel_id=p.parent_id,
            thread_id=p.thread_id,
            message_id=p.message_id,
        )
        data["execution"].update(
            origin_id=str(p.origin_id),
            mapping_id=str(p.mapping_id),
            token_id=str(run.credential.jti),
            recovery_deadline=at(50),
        )
        subject = proofs.Subject(
            p.account_id, "7", p.agent_id, "sample", "change", ProofEvidence.model_validate(data)
        )
        key = run_id(p.tenant_id, "1", p.parent_id, p.thread_id, p.message_id)
        case = Case(run.sessions, p.tenant_id, key, subject)
        trace = []
        snapshots = []
        comparisons = []
        stamp = execution.read_stamp_in

        async def stamped(db, **kwargs):
            result = await stamp(db, **kwargs)
            trace.append("stamp")
            return result

        async def observe(db, facts):
            assert facts.pin == p
            assert await db.scalar(text("SHOW transaction_isolation")) == "repeatable read"
            assert await db.scalar(text("SHOW transaction_read_only")) == "on"
            snapshots.append(await db.connection())
            trace.append("snapshot")
            return await db.scalar(text("SELECT pg_backend_pid()"))

        async def confirm(db, facts, candidate, reference, records):
            assert not snapshots[-1].in_transaction()
            assert await db.scalar(text("SHOW transaction_isolation")) == "read committed"
            assert await db.scalar(text("SHOW transaction_read_only")) == "off"
            assert await db.scalar(text("SELECT pg_backend_pid()")) != candidate
            assert reference == subject and facts.pin == p
            trace.append("confirm")
            comparisons.append(dict(records))
            valid = proofs.Live(facts.origin.expires_at, facts.lease.expires_at)
            return proofs.LockedAuthority(valid, dict.fromkeys(records, valid)), _deadline()

        monkeypatch.setattr(execution, "read_stamp_in", stamped)
        yield SimpleNamespace(
            run=run,
            pin=pin,
            case=case,
            trace=trace,
            snapshots=snapshots,
            comparisons=comparisons,
            observe=observe,
            confirm=confirm,
        )


async def _apply(live, incoming=None, **options):
    def build(callback):
        live.trace.append("build")
        return replace(incoming or live.case.issue(), compare=callback)

    return await execution.run_proof_transaction(
        options.pop("sessions", live.run.sessions),
        pin=options.pop("pin", live.pin),
        owner=options.pop("owner", live.run.lease),
        run=live.case.run,
        deadline=options.pop("deadline", _deadline()),
        build=options.pop("build", build),
        observe=options.pop("observe", live.observe),
        confirm=options.pop("confirm", live.confirm),
        **options,
    )


def _press(row):
    return replace(press(row), requester="7", guild="1", thread="12")


async def _approve(live):
    case = live.case
    row = await case.issue_row()
    await case.post(row)
    result = await case.commit(_press(row), seconds=2)
    assert result.outcome is proofs.Outcome.ANSWERED
    await live.run.clock.set(at(3))
    return result.row


def _retry_clock(monkeypatch, sleep):
    monkeypatch.setattr(
        session_fence_retry,
        "asyncio",
        SimpleNamespace(
            get_running_loop=asyncio.get_running_loop,
            timeout_at=asyncio.timeout_at,
            sleep=sleep,
        ),
    )


async def _no_retry(_delay):
    pytest.fail("Protected work entered acquisition retry")


def _watch_rows(monkeypatch):
    entered = []
    lock = proofs._lock_rows

    async def record(db, *args):
        entered.append(db)
        return await lock(db, *args)

    monkeypatch.setattr(proofs, "_lock_rows", record)
    return entered


async def test_order(live, inspect_pool, monkeypatch):
    case = live.case
    async with case.factory.begin() as writer:
        tenant = await get_tenant(writer, case.tenant)
        assert tenant is not None
        other = await make_platform_principal(
            writer, platform="discord", external_id="8", tenant=tenant
        )
    evidence = case.subject.evidence
    source = evidence.source.model_copy(update={"principal_id": str(other.id)})
    sibling = replace(
        case.subject,
        account_id=other.account_id,
        platform_user_id="8",
        evidence=evidence.model_copy(update={"source": source}),
    )
    peer = await replace(case, subject=sibling).issue_row("peer")
    active, sql = inspect_pool(case.factory.kw["bind"])
    erasures = []
    principal_locks = []
    shared = mux_erasure._lock_shared
    principal = proofs.lock_platform_principal

    async def record(db, subject):
        erasures.append(subject)
        await shared(db, subject)

    async def lock_person(db, *, principal_id):
        principal_locks.append(principal_id)
        return await principal(db, principal_id=principal_id)

    monkeypatch.setattr(mux_erasure, "_lock_shared", record)
    monkeypatch.setattr(proofs, "lock_platform_principal", lock_person)
    result = await _apply(live)
    assert result.outcome is proofs.Outcome.ISSUED and not active
    assert live.comparisons == [{peer.id: sibling}]
    assert live.trace == ["build", "stamp", "snapshot", "stamp", "confirm", "stamp", "stamp"]
    accounts = sorted([case.subject.account_id, other.account_id])
    principals = sorted([live.run.principal_id, other.id])
    assert erasures == accounts + principals
    assert principal_locks == principals
    a = sql[0][0]
    assert len({pid for pid, _, _ in sql}) == 2
    assert all(len(held) == 2 for _, _, held in sql)
    locks = []
    for pid, statement, _ in sql:
        query = " ".join(statement.split())
        if "pg_advisory_xact_lock_shared" in query:
            locks.append("erase")
        elif "pg_try_advisory_xact_lock_shared" in query:
            locks.append("policy" if "current_schema" in query else "grant")
        elif " FOR " in query:
            table = query.split(" FROM ")[1].split()[0]
            locks.append((table, query.split(" FOR ")[-1]))
            if table == "write_proofs":
                assert "ORDER BY write_proofs.id FOR UPDATE" in query
        elif query.startswith(("/* READ COMMITTED */", "/* REPEATABLE READ */")):
            locks.append("A" if pid == a else "B")
            continue
        else:
            continue
        assert pid == a
    assert locks == [
        "A",
        *(["erase"] * 4),
        "policy",
        ("tenants", "NO KEY UPDATE"),
        ("platform_principals", "SHARE"),
        ("platform_principals", "SHARE"),
        ("provider_binding_slot", "SHARE"),
        ("thread_lease", "SHARE"),
        "grant",
        ("turn_origins", "SHARE"),
        ("thread_sessions", "SHARE"),
        "B",
        ("write_proofs", "UPDATE"),
    ]
    assert (await case.rows())[result.row.id] == result.row

    for phase, strength in (("dispatch", "SHARE"), ("release", "UPDATE")):
        sql.clear()
        await reads._decision(live.run, execution, live.pin.execution, phase=phase)
        queries = [" ".join(statement.split()) for _, statement, _ in sql]
        tenant = [q for q in queries if "FROM tenants " in q and " FOR " in q]
        origin = [q for q in queries if "FROM turn_origins " in q and " FOR " in q]
        assert len(tenant) == 1 and tenant[0].endswith(" FOR SHARE")
        assert len(origin) == 1 and origin[0].endswith(f" FOR {strength}")
        assert not any("write_proofs" in q for q in queries)


@pytest.mark.parametrize(
    "writer", ["insert", "undo", "delete", "lease", "restore", "cancel", "margin", "age"]
)
async def test_writer(live, writer, monkeypatch, inspect_pool):
    run, case = live.run, live.case
    claim = writer in ("cancel", "margin", "age")
    row = await _approve(live) if claim else None
    peer = await case.issue_row("peer") if writer == "delete" else None
    waiter = asyncio.get_running_loop().create_future()
    attempts = []
    transitions = []
    reservations = []
    cutoffs = []
    apply = proofs.apply
    transition = proofs._transition
    checkout = execution._Attempt.checkout
    remaining = execution._remaining
    active, _ = inspect_pool(case.factory.kw["bind"])

    def available(bound):
        if writer == "delete" and len(attempts) == 2 and bound == cutoffs[0]:
            return 0
        return remaining(bound)

    async def confirm(*args):
        authority, _ = await live.confirm(*args)
        cutoff = _deadline(1 if not cutoffs else 3)
        cutoffs.append(cutoff)
        return authority, cutoff

    async def reserve(attempt, engine):
        if not attempt.sides:
            if reservations:
                previous = reservations[-1]
                assert previous.released
                assert len(previous.sides) == 2
                assert all(side.returned() for side in previous.sides)
            reservations.append(attempt)
        return await checkout(attempt, engine)

    async def record(db, **kwargs):
        pid = await db.scalar(text("SELECT pg_backend_pid()"))
        xid = await db.scalar(text("SELECT txid_current()"))
        if attempts:
            assert not attempts[0][0].in_transaction()
            assert db is not attempts[0][0]
            assert kwargs["event"] is attempts[0][2]
        attempts.append((db, xid, kwargs["event"]))
        assert len(attempts) <= 2
        if not waiter.done():
            waiter.set_result(pid)
        return await apply(db, **kwargs)

    async def change(db, event, facts):
        transitions.append(facts.now)
        return await transition(db, event, facts)

    async def contend():
        try:
            return await _apply(live, case.claim() if claim else None, confirm=confirm)
        except execution.ExecutionRefused as error:
            return error.reason

    async with case.factory() as db:
        blocker = await db.scalar(text("SELECT pg_backend_pid()"))
        if writer in ("insert", "undo"):
            first = await case.apply(db, case.issue(seconds=10))
            assert first.outcome is proofs.Outcome.ISSUED
        elif writer == "delete":
            await db.execute(delete(WriteProof).where(WriteProof.id == peer.id))
        elif writer in ("lease", "restore"):
            body = run.lease.model_dump(mode="json")
            body["acquired_at"] = (NOW + timedelta(microseconds=1)).isoformat()
            await reads._write_execution_acquisition(db, run, body)
        else:
            held = await proofs.lock_dispatch_proof(
                db, tenant=case.tenant, run=case.run, proof=row.id
            )
            assert held == row
        monkeypatch.setattr(execution, "_remaining", available)
        monkeypatch.setattr(execution._Attempt, "checkout", reserve)
        monkeypatch.setattr(proofs, "apply", record)
        monkeypatch.setattr(proofs, "_transition", change)
        async with asyncio.timeout(3), asyncio.TaskGroup() as group:
            task = group.create_task(contend())
            pid = await waiter
            assert blocker != pid
            await wait_for_origin_lock(case.factory, blocker=blocker, waiter=pid)
            assert len(live.snapshots) == int(claim or writer == "delete")
            if writer == "cancel":
                await run.cancel()
            elif writer == "margin":
                await run.clock.set(at(60))
            elif writer == "age":
                await run.clock.set(row.expires_at)
            elif writer == "lease":
                await run.clock.set(run.lease.expires_at)
            if writer in ("undo", "restore"):
                await db.rollback()
            else:
                await db.commit()
    assert not active
    answer = task.result()
    count = 1 + (writer in ("insert", "delete"))
    assert len(attempts) == len({xid for _, xid, _ in attempts}) == count
    assert len(reservations) == count and all(item.released for item in reservations)
    assert live.trace.count("build") == 1
    rows = await case.rows()
    if writer == "lease":
        assert answer == "changed" and not rows and not transitions
        assert not live.snapshots
    elif writer in ("cancel", "margin"):
        assert answer == ("cancelled" if writer == "cancel" else "expired")
        assert rows == {row.id: row} and not transitions
        assert live.trace.count("stamp") == 2
    elif writer == "age":
        assert answer == proofs.Result(proofs.Outcome.UNCHANGED)
        assert rows[row.id].status == "expired"
        assert rows[row.id].claimed_at is None
        assert transitions == [row.expires_at]
    else:
        expected = proofs.Outcome.REPLAYED if writer == "insert" else proofs.Outcome.ISSUED
        assert answer.outcome is expected and rows == {answer.row.id: answer.row}
        assert answer.row.expires_at == at(10 if writer == "insert" else 20)
        assert transitions == [NOW]
        if writer == "delete":
            assert live.comparisons == [{peer.id: case.subject}, {}]
            assert len(cutoffs) == 2 and cutoffs[0] < cutoffs[1]
            assert len(live.snapshots) == 2
        elif writer == "insert":
            assert live.comparisons == [{answer.row.id: case.subject}]
        else:
            assert live.comparisons == [{}]


@pytest.mark.parametrize("kind", ["policy", "grant", "pool"])
async def test_reservation(live, kind, monkeypatch, inspect_pool, db_preflight, db_schema):
    engine = build_test_engine(db_preflight.url, db_schema, pool_size=2, max_overflow=0)
    sessions = async_sessionmaker(engine)
    active, sql = inspect_pool(engine)
    retries = []
    try:
        if kind == "pool":
            _retry_clock(monkeypatch, _no_retry)
            async with engine.connect():
                with monkeypatch.context() as patch:
                    patch.setattr(engine.pool, "_timeout", 0)
                    with pytest.raises(execution.ExecutionRefused, match="^unavailable$"):
                        await _apply(live, sessions=sessions)
                assert len(active) == 1 and not sql
            assert not active and not live.snapshots
            assert (await _apply(live, sessions=sessions)).outcome is proofs.Outcome.ISSUED
        else:
            async with live.run.sessions() as writer:
                if kind == "policy":
                    await access_policy.lock_policy_writes_exclusive(
                        writer, tenant_id=live.case.tenant
                    )
                else:
                    await writer.execute(
                        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                        {"key": f"turn-origin-session:{live.pin.execution.grant}"},
                    )

                async def retry(_delay):
                    assert not active and not live.snapshots
                    assert not retries
                    retries.append(1)
                    await writer.rollback()

                _retry_clock(monkeypatch, retry)
                assert (await _apply(live, sessions=sessions)).outcome is proofs.Outcome.ISSUED
                assert retries == [1] and live.trace.count("build") == 1
        assert not active and len(live.snapshots) == 1
    finally:
        await engine.dispose()


@pytest.mark.parametrize(
    "bad",
    [
        "pin",
        "malformed-owner",
        "owner",
        "binding",
        "stamp",
        "missing-stamp",
        "event",
        "elapsed",
        "nonfinite",
    ],
)
async def test_input(live, bad, monkeypatch, inspect_pool):
    checkouts = []
    active, sql = inspect_pool(live.case.factory.kw["bind"], checkout_order=checkouts)
    options = {}
    pin = live.pin
    if bad == "pin":
        options["pin"] = replace(pin, execution=replace(pin.execution, fence=True))
    elif bad == "malformed-owner":
        options["owner"] = live.run.lease.model_copy(update={"fence": True})
    elif bad == "owner":
        options["owner"] = live.run.lease.model_copy(
            update={"acquired_at": NOW + timedelta(microseconds=1)}
        )
    elif bad == "binding":
        options["pin"] = replace(pin, execution=replace(pin.execution, generation=2))
    elif bad == "stamp":
        options["pin"] = replace(pin, stamp=replace(pin.stamp, message_id="other"))
    elif bad == "missing-stamp":

        async def absent(*args, **kwargs):
            return None

        monkeypatch.setattr(execution, "read_stamp_in", absent)
    elif bad == "event":
        options["build"] = lambda _: live.case.issue()
    elif bad == "elapsed":

        async def unexpected_checkout(_attempt: object, _engine: object) -> None:
            pytest.fail("An expired request reached checkout")

        monkeypatch.setattr(execution._Attempt, "checkout", unexpected_checkout)
        options["deadline"] = asyncio.get_running_loop().time()
    else:
        options["deadline"] = float("nan")
    calls = []
    grant = execution.lock_origin_grant

    async def record(db, **kwargs):
        calls.append("grant")
        return await grant(db, **kwargs)

    monkeypatch.setattr(execution, "lock_origin_grant", record)
    with pytest.raises(execution.ExecutionRefused) as refused:
        await _apply(live, **options)
    invalid = ("pin", "malformed-owner", "event", "nonfinite")
    expected = "invalid" if bad in invalid else "unavailable" if bad == "elapsed" else "changed"
    assert refused.value.reason == expected
    assert calls == (["grant"] if bad in ("stamp", "missing-stamp") else [])
    statements = " ".join(query for _, query, _ in sql)
    assert ("FROM thread_lease" in statements) == (bad in ("owner", "stamp", "missing-stamp"))
    if bad in (*invalid, "elapsed"):
        assert not checkouts and not sql
    assert not active and not live.snapshots and not await live.case.rows()


@pytest.mark.parametrize(
    "field",
    [
        "tenant",
        "account_id",
        "agent_id",
        "platform_user_id",
        "principal_id",
        "provider_session_id",
        "message_id",
        "parent_channel_id",
        "thread_id",
        "origin_id",
        "mapping_id",
    ],
)
async def test_reference(live, field, monkeypatch, inspect_pool):
    active, sql = inspect_pool(live.case.factory.kw["bind"])
    reached = []

    async def substitute(db, tenant, event, incoming, discovery, principals):
        reached.append(field)
        subject = incoming
        evidence = subject.evidence
        if field == "tenant":
            tenant = uuid4()
        elif field in ("account_id", "agent_id"):
            subject = replace(subject, **{field: uuid4()})
        elif field == "platform_user_id":
            subject = replace(subject, platform_user_id="8")
        elif field in ("origin_id", "mapping_id"):
            identity = evidence.execution.model_copy(update={field: str(uuid4())})
            subject = replace(subject, evidence=evidence.model_copy(update={"execution": identity}))
        else:
            value = str(uuid4()) if field == "principal_id" else "other"
            source = evidence.source.model_copy(update={field: value})
            subject = replace(subject, evidence=evidence.model_copy(update={"source": source}))
        return await event.compare(db, tenant, subject, {})

    monkeypatch.setattr(proofs, "_compare", substitute)
    with pytest.raises(execution.ExecutionRefused, match="^changed$"):
        await _apply(live)
    assert reached == [field]
    assert not any("FROM provider_binding_slot" in query for _, query, _ in sql)
    assert not live.snapshots and not live.comparisons and not active
    assert not await live.case.rows()


@pytest.mark.parametrize("kind", ["early", "missing", "tenant"])
async def test_store(live, kind, monkeypatch, inspect_pool):
    active, sql = inspect_pool(live.case.factory.kw["bind"])
    rows = _watch_rows(monkeypatch)
    pin = live.pin
    incoming = proofs.EnableAck(uuid4(), compare=compare)
    if kind == "early":
        incoming = live.case.issue(policy=Decision.READ)
    elif kind == "tenant":
        pin = replace(pin, execution=replace(pin.execution, tenant_id=uuid4()))
    with pytest.raises(execution.ExecutionRefused, match="^changed$"):
        await _apply(live, incoming, pin=pin)
    assert len(rows) == int(kind == "missing")
    tenant_sql = [q for _, q, _ in sql if "FROM tenants" in q and "FOR NO KEY UPDATE" in q]
    assert len(tenant_sql) == int(kind != "early")
    assert not live.snapshots and not live.comparisons and not active
    assert not await live.case.rows()


@pytest.mark.parametrize(
    "stage",
    [
        "stamp",
        "cancel",
        "root",
        "session",
        "direct",
        "foreign",
        "stale",
        "cutoff",
        "malformed",
        "deadline",
        "missing",
        "execution",
    ],
)
async def test_callback(live, stage, monkeypatch, inspect_pool):
    active, sql = inspect_pool(live.case.factory.kw["bind"])
    rows = _watch_rows(monkeypatch)
    stamp = execution.read_stamp_in
    remaining = execution._remaining
    deadline = _deadline(300)
    expired = set()
    attempted = []
    after_confirm = []

    def available(bound):
        if bound in expired:
            return 0
        return remaining(bound)

    async def stamped(db, **kwargs):
        seen = await stamp(db, **kwargs)
        if stage == "stamp" and live.trace.count("stamp") == 2:
            return replace(seen, author_id="8")
        return seen

    async def observe(db, facts):
        value = await live.observe(db, facts)
        if stage == "cancel":
            await live.run.cancel()
        return value

    async def confirm(db, facts, candidate, reference, records):
        authority, cutoff = await live.confirm(db, facts, candidate, reference, records)
        if stage == "root":
            await db.rollback()
            await db.begin()
            after_confirm.append(len(sql))
        elif stage == "session":
            await reads._write_marker(live.run, db, "unsafe")
            event.listen(db.sync_session, "before_commit", lambda _: attempted.append(1))
            await db.commit()
        elif stage == "direct":
            await reads._write_marker(live.run, db, "unsafe")
            await (await db.connection()).commit()
        elif stage == "foreign":
            await asyncio.create_task(db.scalar(text("SELECT 73")))
        elif stage == "stale":
            await live.snapshots[-1].execute(text("SELECT 74"))
        elif stage == "cutoff":
            cutoff = asyncio.get_running_loop().time()
        elif stage == "malformed":
            cutoff = float("nan")
        elif stage == "deadline":
            expired.add(deadline)
        elif stage == "missing":
            raise NoResultFound("unrelated lookup")
        elif stage == "execution":
            cutoff = _deadline(200)
            seconds = (facts.lease.expires_at - facts.checked_at).total_seconds() - 30
            expired.add(facts.sampled_at + seconds)
        return authority, cutoff

    monkeypatch.setattr(execution, "_remaining", available)
    monkeypatch.setattr(execution, "read_stamp_in", stamped)
    work = _apply(live, observe=observe, confirm=confirm, deadline=deadline)
    if stage == "missing":
        with pytest.raises(NoResultFound, match="unrelated lookup"):
            await work
    else:
        expected = {
            "stamp": "changed",
            "cancel": "cancelled",
            "cutoff": "expired",
            "deadline": "unavailable",
            "execution": "expired",
        }
        with pytest.raises(execution.ExecutionRefused) as refused:
            await work
        assert refused.value.reason == expected.get(stage, "invalid")
    if stage in ("stamp", "cancel"):
        assert not live.comparisons
    if stage == "root":
        assert after_confirm == [len(sql)]
    if stage == "deadline":
        expired.clear()
        pending = list(execution._disposals)
        if pending:
            await asyncio.gather(*pending)
    assert not rows and not attempted
    assert not any("SELECT 73" in q or "SELECT 74" in q for _, q, _ in sql)
    assert not active and not await live.case.rows()
    assert await reads._read_marker(live.run) != "unsafe"


@pytest.mark.parametrize("stage", ["blocked", "suppressed"])
async def test_cancellation(live, stage, monkeypatch, inspect_pool):
    active, _ = inspect_pool(live.case.factory.kw["bind"])
    rows = _watch_rows(monkeypatch)
    ready = asyncio.Event()
    caught = []

    async def observe(db, facts):
        candidate = await live.observe(db, facts)
        if stage == "blocked":
            ready.set()
            await asyncio.Future()
        return candidate

    async def confirm(*args):
        answer = await live.confirm(*args)
        if stage == "suppressed":
            owner = asyncio.current_task()
            owner.cancel()
            try:
                await asyncio.sleep(0)
            except asyncio.CancelledError:
                caught.append(owner.cancelling())
        return answer

    async with asyncio.timeout(3), asyncio.TaskGroup() as group:
        task = group.create_task(_apply(live, observe=observe, confirm=confirm))
        if stage == "blocked":
            await ready.wait()
            task.cancel()
    assert task.cancelled()
    assert caught == ([1] if stage == "suppressed" else [])
    assert not rows and not active and not await live.case.rows()


@pytest.mark.parametrize("fault", ["compare", "clock", "twice", "broken", "poison", "return"])
async def test_integrity(live, fault, monkeypatch, inspect_pool):
    active, sql = inspect_pool(live.case.factory.kw["bind"])
    apply = proofs.apply
    bind = execution._Use.bind
    attempts = []
    bound = []
    checkpoints = []

    def record(use, tx):
        bound.append(tx)
        bind(use, tx)

    async def corrupt(db, **kwargs):
        attempts.append(db)
        assert len(attempts) == 1
        callback = kwargs["event"].compare
        if fault == "compare":
            async with live.case.factory() as other:
                checkpoints.append(len(sql))
                await callback(other, live.case.tenant, live.case.subject, {})
        if fault == "clock":
            clock = kwargs["clock"]

            async def wrong_clock(_db):
                async with live.case.factory() as other:
                    checkpoints.append(len(sql))
                    return await clock(other)

            kwargs["clock"] = wrong_clock
        if fault == "broken":
            await db.rollback()
            await db.begin()
            raise proofs.Rediscover
        if fault == "poison":
            with pytest.raises(execution.ExecutionRefused, match="^invalid$"):
                await asyncio.create_task(db.scalar(text("SELECT 75")))
            raise proofs.Rediscover
        result = await apply(db, **kwargs)
        if fault == "twice":
            checkpoints.append(len(sql))
            await callback(db, live.case.tenant, live.case.subject, {})
        if fault == "return":
            await db.rollback()
            await db.begin()
        return result

    monkeypatch.setattr(execution._Use, "bind", record)
    monkeypatch.setattr(proofs, "apply", corrupt)
    expected = "changed" if fault == "clock" else "invalid"
    with pytest.raises(execution.ExecutionRefused, match=f"^{expected}$"):
        await _apply(live)
    if fault in ("compare", "clock", "twice"):
        assert checkpoints == [len(sql)]
    assert len(attempts) == 1 and not bound and not active
    assert not await live.case.rows()


@pytest.mark.parametrize("stage", ["snapshot", "rows", "clock"])
async def test_boundary(live, stage, monkeypatch, inspect_pool):
    active, sql = inspect_pool(live.case.factory.kw["bind"])
    snapshot = execution._ProtectedTransaction.snapshot
    lock = proofs._lock_rows
    clock = mux_state.database_clock
    checkpoints = []
    transitions = []

    async def restart(db):
        await db.rollback()
        await db.begin()
        checkpoints.append(len(sql))

    @asynccontextmanager
    async def replaced(tx):
        async with snapshot(tx) as db:
            yield db
        if stage == "snapshot":
            await restart(tx.original.db)

    async def locked(db, *args):
        result = await lock(db, *args)
        if stage == "rows":
            await restart(db)
        return result

    async def sampled(db):
        now = await clock(db)
        if stage == "clock" and live.trace.count("stamp") == 3 and not checkpoints:
            await restart(db)
        return now

    async def unexpected(*args):
        transitions.append(1)
        pytest.fail("The store used a replaced transaction")

    with monkeypatch.context() as patch:
        patch.setattr(execution._ProtectedTransaction, "snapshot", replaced)
        patch.setattr(proofs, "_lock_rows", locked)
        patch.setattr(mux_state, "database_clock", sampled)
        patch.setattr(proofs, "_transition", unexpected)
        with pytest.raises(execution.ExecutionRefused, match="^invalid$"):
            await _apply(live)
    assert mux_state.database_clock is clock
    assert checkpoints == [len(sql)]
    assert not transitions and not active and not await live.case.rows()


@pytest.mark.parametrize("kind", ["origin", "margin", "recovery", "short"])
async def test_tick(live, kind, monkeypatch, inspect_pool):
    run = live.run
    if kind == "origin":
        await run.set_origin(expires_at=at(10))
    elif kind == "margin":
        async with run.sessions.begin() as db:
            await mux_state.renew_lease(
                db, run.lease, clock=run.clock.read, ttl=timedelta(seconds=45)
            )
    elif kind == "short":
        await run.set_origin(expires_at=at(45))
    active, _ = inspect_pool(run.sessions.kw["bind"])
    stamp = execution.read_stamp_in
    remaining = execution._remaining
    transitions = []
    samples = []

    async def confirm(*args):
        authority, _ = await live.confirm(*args)
        if kind == "short":
            await run.clock.set(at(40))
        return authority, _deadline(200)

    async def stamped(db, **kwargs):
        seen = await stamp(db, **kwargs)
        if live.trace.count("stamp") == 3:
            samples.append(run.clock.now())
            if kind != "short":
                seconds = {"origin": 10, "margin": 15, "recovery": 50}
                await run.clock.set(at(seconds[kind]))
        return seen

    def available(bound):
        if kind == "short" and samples and 0 < remaining(bound) < 8:
            return 0
        return remaining(bound)

    async def unexpected(*args):
        transitions.append(1)
        pytest.fail("A bound was lost between the stamp and transition")

    monkeypatch.setattr(execution, "_remaining", available)
    monkeypatch.setattr(execution, "read_stamp_in", stamped)
    monkeypatch.setattr(proofs, "_transition", unexpected)
    with pytest.raises(execution.ExecutionRefused, match="^expired$"):
        await _apply(live, confirm=confirm, deadline=_deadline(300))
    assert samples == [at(40) if kind == "short" else NOW]
    assert not transitions and not active and not await live.case.rows()


@pytest.mark.parametrize("kind", ["replay", "disable", "unchanged"])
async def test_claimed(live, kind):
    await _approve(live)
    row = await live.case.claimed()
    await live.run.clock.set(row.expires_at)
    if kind == "replay":
        incoming = live.case.issue()
        expected = proofs.Outcome.REPLAYED
    elif kind == "disable":
        incoming = proofs.EnableAck(row.id, compare=compare)
        expected = proofs.Outcome.DISABLE
    else:
        incoming = _press(row)
        expected = proofs.Outcome.UNCHANGED
    result = await _apply(live, incoming)
    assert result == proofs.Result(expected, row)
    assert await live.case.rows() == {row.id: row}


@pytest.mark.parametrize(
    "stage",
    [
        "rollback",
        "cancel",
        "age",
        "timely",
        "publication",
        "margin",
        "lost",
        "late",
        "ack",
        "busy",
        "rediscover",
        "pending",
        "approved",
        "dispose",
    ],
)
async def test_commit(live, monkeypatch, inspect_pool, stage):
    case = live.case
    if stage == "pending":
        incoming = case.issue()
        positive = proofs.Outcome.ISSUED
    elif stage == "approved":
        posted = await case.issue_row()
        await case.post(posted)
        await live.run.clock.set(at(2))
        incoming = _press(posted)
        positive = proofs.Outcome.ANSWERED
    else:
        await _approve(live)
        incoming = case.claim()
        positive = proofs.Outcome.CLAIMED
    before = await case.rows()
    active, _ = inspect_pool(case.factory.kw["bind"])
    transition = proofs._transition
    commit = AsyncSession.commit
    dispose = execution._Attempt.dispose
    remaining = execution._remaining
    attempts = []
    commits = []
    releases = []
    expired = set()
    cutoff = _deadline(2)

    def available(bound):
        return 0 if bound in expired else remaining(bound)

    async def change(db, event, facts):
        assert not attempts
        result = await transition(db, event, facts)
        assert result.outcome is positive
        attempts.append(db)
        if stage == "rollback":
            raise reads.CallerError
        if stage == "busy":
            raise session_fence_retry.FenceUnavailable(_deadline())
        if stage == "rediscover":
            raise proofs.Rediscover
        if stage == "cancel":
            await live.run.cancel()
        if stage in ("age", "pending", "approved"):
            await live.run.clock.set(result.row.expires_at)
        if timed:
            await live.run.clock.set(result.row.expires_at - timedelta(milliseconds=750))
        if stage == "margin":
            await live.run.clock.set(at(60))
        return result

    async def acknowledge(db):
        await commit(db)
        if db in attempts:
            commits.append(db)
            if stage == "lost":
                raise OperationalError("commit", {}, RuntimeError("lost"))

    async def release(attempt):
        ok = await dispose(attempt)
        assert ok and attempt.released
        releases.append(attempt)
        if stage == "late":
            expired.add(cutoff)
        return stage != "dispose"

    async def confirm(*args):
        authority, _ = await live.confirm(*args)
        return authority, cutoff

    async def timed_claim():
        stamp = execution.read_stamp_in
        clock = mux_state.database_clock
        start = asyncio.get_running_loop().time()
        elapsed = 0.0

        def monotonic():
            if stage == "publication" and releases:
                return start + 0.75
            return start + elapsed

        async def stamped(db, **kwargs):
            nonlocal elapsed
            seen = await stamp(db, **kwargs)
            if attempts:
                await live.run.clock.set(live.run.clock.now() + timedelta(milliseconds=500))
                elapsed = 0.5
            return seen

        async def sampled(db):
            nonlocal elapsed
            now = await clock(db)
            if elapsed == 0.5:
                assert now == next(iter(before.values())).expires_at - timedelta(milliseconds=250)
                elapsed += 0.125
            return now

        loop = SimpleNamespace(time=monotonic)
        local = SimpleNamespace(**vars(asyncio))
        with monkeypatch.context() as patch:
            patch.setattr(local, "get_running_loop", lambda: loop)
            patch.setattr(execution, "asyncio", local)
            patch.setattr(execution, "read_stamp_in", stamped)
            patch.setattr(mux_state, "database_clock", sampled)
            return await _apply(live, incoming, confirm=confirm)

    _retry_clock(monkeypatch, _no_retry)
    monkeypatch.setattr(execution, "_remaining", available)
    monkeypatch.setattr(execution._Attempt, "dispose", release)
    monkeypatch.setattr(proofs, "_transition", change)
    monkeypatch.setattr(AsyncSession, "commit", acknowledge)
    timed = stage in ("timely", "publication")
    work = timed_claim() if timed else _apply(live, incoming, confirm=confirm)
    publishes = stage in ("ack", "timely")
    if publishes:
        answer = await work
        assert answer.outcome is proofs.Outcome.CLAIMED
    elif stage == "rollback":
        with pytest.raises(reads.CallerError):
            await work
    else:
        expected = {
            "cancel": "cancelled",
            "lost": "unavailable",
            "busy": "unavailable",
            "rediscover": "unavailable",
            "dispose": "unavailable",
        }
        with pytest.raises(execution.ExecutionRefused) as refused:
            await work
        assert refused.value.reason == expected.get(stage, "expired")
    committed = publishes or stage in ("lost", "late", "dispose", "publication")
    assert len(attempts) == 1 and len(commits) == int(committed)
    assert len(releases) == 1 and not active
    rows = await case.rows()
    if committed:
        assert len(rows) == 1
        stored = next(iter(rows.values()))
        assert stored.status == "claimed" and stored.claimed_at == at(3)
        if publishes:
            assert answer.row == stored
    else:
        assert rows == before


@pytest.mark.parametrize("fault", ["dispose", "missing"])
async def test_rediscovery(live, fault, monkeypatch, inspect_pool):
    active, _ = inspect_pool(live.case.factory.kw["bind"])
    apply = proofs.apply
    dispose = execution._Attempt.dispose
    attempts = []
    releases = []

    async def changed(*args):
        raise proofs.Rediscover

    async def record(db, **kwargs):
        attempts.append(db)
        if len(attempts) == 1:
            return await apply(db, **kwargs)
        assert fault == "missing" and len(attempts) == 2
        assert len(releases) == 1
        await kwargs["clock"](db)
        pytest.fail("A new attempt inherited the old comparison")

    async def release(attempt):
        ok = await dispose(attempt)
        assert ok and attempt.released
        releases.append(attempt)
        return fault != "dispose"

    monkeypatch.setattr(proofs, "_lock_rows", changed)
    monkeypatch.setattr(proofs, "apply", record)
    monkeypatch.setattr(execution._Attempt, "dispose", release)
    expected = "unavailable" if fault == "dispose" else "changed"
    with pytest.raises(execution.ExecutionRefused, match=f"^{expected}$"):
        await _apply(live)
    count = 1 if fault == "dispose" else 2
    assert len(attempts) == len(releases) == count
    assert len(live.comparisons) == 1 and live.trace.count("build") == 1
    assert not active and not await live.case.rows()


async def test_rediscovery_refuses_driver_restart(live, inspect_pool):
    case = live.case
    peer = await case.issue_row("peer")
    engine = case.factory.kw["bind"]
    active, sql = inspect_pool(engine)
    restarted = []

    async def confirm(db, facts, candidate, reference, records):
        assert not restarted, "A replacement transaction entered another comparison"
        assert records == {peer.id: case.subject}
        authority = await live.confirm(db, facts, candidate, reference, records)
        await db.execute(delete(WriteProof).where(WriteProof.id == peer.id))
        return authority

    def restart(connection, cursor, statement, params, context, many):
        query = " ".join(statement.split())
        if "ORDER BY write_proofs.id FOR UPDATE" in query and not restarted:
            reads._restart_driver(connection)
            restarted.append(len(sql))

    event.listen(engine.sync_engine, "after_cursor_execute", restart)
    try:
        with pytest.raises(execution.ExecutionRefused, match="^invalid$"):
            await _apply(live, confirm=confirm)
    finally:
        event.remove(engine.sync_engine, "after_cursor_execute", restart)

    assert restarted == [len(sql)], "Rediscovery must refuse before another acquisition"
    assert len(live.comparisons) == 1
    assert not active
    assert await case.rows() == {peer.id: peer}
    assert not active
