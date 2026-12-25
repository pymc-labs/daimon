"""Approval transactions through independent PostgreSQL connections."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime
from uuid import UUID, uuid4

import pytest
from daimon.core._models import Tenant, WriteProof
from daimon.core.door_approval import Decision, decide, run_id
from daimon.core.purge import purge_account, purge_principal
from daimon.core.stores import host_call_cards
from daimon.core.stores import write_proofs as proofs
from daimon.core.stores.access_policy import lock_access_policy
from daimon.core.stores.mux_state import fixed_clock
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_platform_principal
from sqlalchemy import event as sql_event
from sqlalchemy import select, text, update
from sqlalchemy.exc import DBAPIError, ProgrammingError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from structlog.testing import capture_logs

from .write_proof_support import LIVE, Case, at, compare, only, press, settlement
from .write_proof_support import case as case


@contextmanager
def observe_sql(engine: AsyncEngine, predicate: Callable[[str], bool]) -> Iterator[asyncio.Event]:
    reached = asyncio.Event()

    def before_cursor(_conn, _cursor, statement, _parameters, _context, _executemany) -> None:
        if predicate(statement):
            reached.set()

    sql_event.listen(engine.sync_engine, "before_cursor_execute", before_cursor)
    try:
        yield reached
    finally:
        sql_event.remove(engine.sync_engine, "before_cursor_execute", before_cursor)


def tenant_lock(statement: str) -> bool:
    return statement.startswith("SELECT tenants.id ") and "FOR NO KEY UPDATE" in statement


async def race(
    case: Case,
    engine: AsyncEngine,
    first: proofs.Event,
    second: proofs.Event,
    *,
    rollback: bool,
    first_at: int,
    second_at: int,
) -> tuple[proofs.Result, proofs.Result]:
    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks, case.factory() as session:
        await session.begin()
        before = await case.apply(session, first, seconds=first_at)
        with observe_sql(engine, tenant_lock) as waiting:
            competing = tasks.create_task(case.commit(second, seconds=second_at))
            await waiting.wait()
            if rollback:
                await session.rollback()
            else:
                await session.commit()
    return before, competing.result()


@pytest.mark.parametrize("peer_case", ["over_limit", "unreadable", "indistinguishable"])
async def test_observe_unsent_card_warns_when_a_peer_cannot_be_ruled_out(
    case: Case, peer_case: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    await case.answered()
    unsent = await case.issue_row("unsent", seconds=5)
    claimed = await case.claimed()
    await case.commit(proofs.Expire(unsent.id), seconds=6)
    if peer_case == "over_limit":
        monkeypatch.setattr(proofs, "_CARD_PEER_LIMIT", 1)
        extra = await case.issue_row("extra")
        async with case.factory.begin() as session:
            await session.execute(
                update(WriteProof)
                .where(WriteProof.id.in_((claimed.id, extra.id)))
                .values(arguments='{"person":{"name":"another item"}}')
            )
    else:
        evidence = unsent.evidence.model_dump(mode="json")
        evidence["authority"]["destination_key"] = "known-destination"
        proof, values = (
            (claimed.id, {"arguments": "{"})
            if peer_case == "unreadable"
            else (unsent.id, {"evidence": evidence})
        )
        async with case.factory.begin() as session:
            await session.execute(update(WriteProof).where(WriteProof.id == proof).values(**values))
    async with case.factory() as session:
        observed = await proofs.observe_card_proof(
            session, tenant=case.tenant, run=case.run, proof=unsent.id, clock=fixed_clock(at(7))
        )
    assert observed is not None
    assert observed.row.status == "expired"
    assert observed.check_before_retry


@pytest.mark.parametrize("approved", [False, True])
async def test_observe_unsent_card_watches_approved_twin_past_expiry(
    case: Case, approved: bool
) -> None:
    twin = await (case.answered("twin") if approved else case.issue_row("twin"))
    unsent = await case.issue_row("unsent", seconds=5)
    await case.commit(proofs.Expire(unsent.id), seconds=6)
    async with case.factory() as session:
        observed = await proofs.observe_card_proof(
            session,
            tenant=case.tenant,
            run=case.run,
            proof=unsent.id,
            clock=fixed_clock(at(21 if approved else 7)),
            include_pending=False,
        )
    assert observed is not None
    assert observed.twin_watch_at == (twin.expires_at if approved else None)


@pytest.mark.parametrize("rollback", [False, True])
async def test_duplicate_issue_rediscovery_preserves_original(
    case: Case,
    db_committing_engine: AsyncEngine,
    rollback: bool,
) -> None:
    first, second = await race(
        case,
        db_committing_engine,
        case.issue(),
        case.issue(seconds=60),
        rollback=rollback,
        first_at=0,
        second_at=1,
    )
    assert first.outcome is proofs.Outcome.ISSUED
    assert second.outcome is (proofs.Outcome.ISSUED if rollback else proofs.Outcome.REPLAYED)
    assert first.row is not None and second.row is not None
    assert first.row.id == second.row.id
    assert await case.rows() == {second.row.id: second.row}
    assert second.row.expires_at == (at(61) if rollback else at(20))


@pytest.mark.parametrize("first_answer", [proofs.Answer.APPROVE, proofs.Answer.DENY])
@pytest.mark.parametrize("rollback", [False, True])
async def test_competing_answers_preserve_first_commit(
    case: Case,
    db_committing_engine: AsyncEngine,
    first_answer: proofs.Answer,
    rollback: bool,
) -> None:
    row = await case.issue_row()
    await case.post(row)
    other = proofs.Answer.DENY if first_answer == proofs.Answer.APPROVE else proofs.Answer.APPROVE
    first, second = await race(
        case,
        db_committing_engine,
        press(row, first_answer),
        press(row, other),
        rollback=rollback,
        first_at=2,
        second_at=3,
    )
    assert first.outcome is proofs.Outcome.ANSWERED
    assert second.outcome is (proofs.Outcome.ANSWERED if rollback else proofs.Outcome.UNCHANGED)
    assert second.row is not None
    answer = other if rollback else first_answer
    assert second.row.status == ("approved" if answer == proofs.Answer.APPROVE else "denied")
    assert second.row.answered_at == (at(3) if rollback else at(2))
    assert await case.rows() == {row.id: second.row}


@pytest.mark.parametrize("first_kind", ["stop", "claim"])
@pytest.mark.parametrize("rollback", [False, True])
async def test_stop_claim_both_commit_orders(
    case: Case,
    db_committing_engine: AsyncEngine,
    first_kind: str,
    rollback: bool,
) -> None:
    row = await case.answered()
    stop = proofs.Stop(case.subject.evidence.execution)
    claim = case.claim()
    first, second = (stop, claim) if first_kind == "stop" else (claim, stop)
    await race(
        case, db_committing_engine, first, second, rollback=rollback, first_at=3, second_at=4
    )
    state = (await case.rows())[row.id]
    claim_committed = (first_kind == "claim") != rollback
    assert state.status == ("claimed" if claim_committed else "retired")
    if claim_committed:
        reply = await case.commit(settlement(state, proofs.Success("created 42")), seconds=5)
        assert reply.row is not None and reply.row.status == "done"
    else:
        assert state.claimed_at is None


@pytest.mark.parametrize("rollback", [True, False])
async def test_permit_requires_consumed_commit(
    case: Case, db_committing_engine: AsyncEngine, rollback: bool
) -> None:
    row = await case.answered()
    first, second = await race(
        case,
        db_committing_engine,
        case.claim(),
        case.claim(),
        rollback=rollback,
        first_at=3,
        second_at=4,
    )
    assert first.row is not None and first.row.claimed_at == at(3)
    if rollback:
        assert second.row is not None and second.row.claimed_at == at(4)
        assert (await case.rows())[row.id] == second.row
    else:
        assert second == proofs.Result(proofs.Outcome.WAIT)
        assert (await case.rows())[row.id] == first.row
    assert (await case.commit(case.claim(), seconds=5)).outcome is proofs.Outcome.WAIT


@pytest.mark.parametrize("kind", ["answer", "claim"])
async def test_claim_clock_after_lock(
    case: Case, db_committing_engine: AsyncEngine, kind: str
) -> None:
    row = await case.issue_row()
    await case.post(row)
    if kind == "claim":
        assert (await case.commit(press(row), seconds=3)).outcome is proofs.Outcome.ANSWERED
    operation = press(row) if kind == "answer" else case.claim()
    sample = at(19)

    async def clock(_session: AsyncSession) -> datetime:
        return sample

    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks, case.factory.begin() as holder:
        await lock_access_policy(holder, tenant_id=case.tenant)
        with observe_sql(db_committing_engine, tenant_lock) as waiting:
            result = tasks.create_task(case.commit(operation, clock=clock))
            await waiting.wait()
            sample = at(20)
    assert (await case.rows())[row.id].status == "expired"
    assert result.result().row is None or result.result().row.claimed_at is None


@pytest.mark.parametrize("first_kind", ["expire", "press"])
@pytest.mark.parametrize("rollback", [False, True])
async def test_expiry_and_press_commit_or_rollback(
    case: Case,
    db_committing_engine: AsyncEngine,
    first_kind: str,
    rollback: bool,
) -> None:
    row = await case.issue_row()
    await case.post(row)
    expire, answer = proofs.Expire(row.id), press(row, proofs.Answer.DENY)
    expire_first = first_kind == "expire"
    await race(
        case,
        db_committing_engine,
        expire if expire_first else answer,
        answer if expire_first else expire,
        rollback=rollback,
        first_at=20 if expire_first else 19,
        second_at=19 if expire_first else 20,
    )
    status = "expired" if expire_first != rollback else "denied"
    assert (await case.rows())[row.id].status == status


@pytest.mark.parametrize(
    "resolution", [proofs.Success("created 42"), proofs.WriteResolution.REFUSED]
)
async def test_exact_replay_precedes_repeat_block(
    case: Case,
    resolution: proofs.Success | proofs.WriteResolution,
) -> None:
    row = await case.answered()
    assert (await case.commit(case.issue(), seconds=2)).outcome is proofs.Outcome.REPLAYED
    claimed = await case.claimed()
    loss = await case.commit(settlement(claimed, proofs.WriteResolution.LOST), seconds=4)
    lost_execution = replace(case.issue(), compare=only(proofs.Unavailable.INVALIDATED, {}))

    assert loss.row is not None
    assert (await case.commit(lost_execution, seconds=5)) == proofs.Result(
        proofs.Outcome.REPLAYED, loss.row
    )
    assert (await case.commit(case.issue("new"), seconds=5)).outcome is proofs.Outcome.UNCONFIRMED

    final = await case.commit(settlement(claimed, resolution), seconds=6)
    assert (await case.commit(lost_execution, seconds=7)) == proofs.Result(
        proofs.Outcome.REPLAYED, final.row
    )
    assert final.row is not None and final.row.unconfirmed_at == at(4)
    assert set(await case.rows()) == {row.id}


async def test_replay_retires_invalid_unused_record_without_returning_a_new_issue(
    case: Case,
) -> None:
    row = await case.answered()
    missing = replace(case.issue(), compare=only(proofs.Unavailable.UNKNOWN, {}))
    stale = replace(
        case.issue(),
        compare=only(proofs.Unavailable.INVALIDATED, {row.id: proofs.Unavailable.INVALIDATED}),
    )
    assert await case.commit(missing, seconds=4) == proofs.Result(proofs.Outcome.REPLAYED, row)
    result = await case.commit(stale, seconds=5)
    assert result.outcome is proofs.Outcome.REPLAYED
    assert result.row is not None and result.row.status == "retired"
    assert result.row.expires_at == at(20)


@pytest.mark.parametrize("live_twin", [True, False])
async def test_expired_twin_does_not_hide_live_claim(case: Case, live_twin: bool) -> None:
    older = await case.answered("older", timeout=5)
    later = await case.answered("later", timeout=20 if live_twin else 4, created=1)
    result = await case.commit(case.claim(), seconds=5)
    rows = await case.rows()
    assert rows[older.id].status == "expired"
    if live_twin:
        assert result.outcome is proofs.Outcome.CLAIMED
        assert result.row == rows[later.id]
        assert rows[later.id].status == "claimed"
    else:
        assert result.outcome is proofs.Outcome.UNCHANGED
        assert rows[later.id].status == "expired"


@pytest.mark.parametrize("execution_valid", [True, False])
async def test_invalid_twin_does_not_hide_live_claim(case: Case, execution_valid: bool) -> None:
    older = await case.answered("older")
    later = await case.answered("later", created=1)
    execution = LIVE if execution_valid else proofs.Unavailable.INVALIDATED
    claim = replace(
        case.claim(),
        compare=only(execution, {older.id: proofs.Unavailable.INVALIDATED, later.id: LIVE}),
    )
    result = await case.commit(claim, seconds=4)
    rows = await case.rows()
    assert rows[older.id].status == "retired"
    assert rows[later.id].status == ("claimed" if execution_valid else "retired")
    assert result.outcome is (proofs.Outcome.CLAIMED if execution_valid else proofs.Outcome.REFUSED)


async def test_changed_arguments_leave_grant_unused(case: Case) -> None:
    row = await case.answered()
    result = await case.commit(case.claim({"person": {"name": "item-a", "n": 2}}), seconds=4)
    assert result == proofs.Result(proofs.Outcome.UNCHANGED)
    assert await case.rows() == {row.id: row}
    result = await case.commit(case.claim(b'{"person":{"n":1.00,"name":"item-a"}}'), seconds=5)
    assert result.row is not None and result.row.arguments == '{"person":{"name":"item-a","n":1}}'


async def test_other_admin_cannot_press(case: Case) -> None:
    row = await case.issue_row()
    await case.post(row)
    for false_control in (
        replace(press(row), requester="admin"),
        replace(press(row), thread="other"),
        replace(press(row), message="copy"),
        replace(press(row), enabled_control=False),
    ):
        assert await case.commit(false_control) == proofs.Result(proofs.Outcome.REFUSED)
    allowed = await case.commit(press(row), seconds=2)
    assert allowed.outcome is proofs.Outcome.ANSWERED


async def test_local_timeout_cannot_deny_committed_press(case: Case) -> None:
    row = await case.issue_row()
    await case.post(row)
    answer = await case.commit(press(row), seconds=19)
    assert answer.row is not None
    assert (
        await case.commit(proofs.Expire(row.id), seconds=19)
    ).outcome is proofs.Outcome.UNCHANGED
    assert (await case.rows())[row.id] == answer.row


@pytest.mark.parametrize("first_kind", ["ack", "press"])
@pytest.mark.parametrize("rollback", [False, True])
async def test_press_between_enable_and_ack(
    case: Case,
    db_committing_engine: AsyncEngine,
    first_kind: str,
    rollback: bool,
) -> None:
    row = await case.issue_row()
    await case.post(row)
    ack = proofs.EnableAck(row.id, compare=compare)
    press_first = first_kind == "press"
    first, second = await race(
        case,
        db_committing_engine,
        press(row) if press_first else ack,
        ack if press_first else press(row),
        rollback=rollback,
        first_at=2,
        second_at=3,
    )
    assert first.outcome is (proofs.Outcome.ANSWERED if press_first else proofs.Outcome.ENABLED)
    assert second.outcome is (
        (proofs.Outcome.ENABLED if rollback else proofs.Outcome.DISABLE)
        if press_first
        else proofs.Outcome.ANSWERED
    )
    after = (await case.rows())[row.id]
    assert after.status == ("pending" if press_first and rollback else "approved")
    assert after.card.message_ids == (f"card-{row.id}",)


@pytest.mark.parametrize("ends", ["stop", "expiry"])
@pytest.mark.parametrize("first_kind", ["post", "end"])
@pytest.mark.parametrize("rollback", [False, True])
async def test_partial_post_and_late_message_id(
    case: Case,
    db_committing_engine: AsyncEngine,
    ends: str,
    first_kind: str,
    rollback: bool,
) -> None:
    row = await case.issue_row()
    assert (
        await case.commit(proofs.Post(row.id, 0, "part-one", False, compare=compare))
    ).outcome is proofs.Outcome.FRAGMENT_RECORDED
    final = proofs.Post(row.id, 1, f"card-{row.id}", True, compare=compare)
    end = proofs.Stop(case.subject.evidence.execution) if ends == "stop" else proofs.Expire(row.id)
    post_first = first_kind == "post"
    first, second = await race(
        case,
        db_committing_engine,
        final if post_first else end,
        end if post_first else final,
        rollback=rollback,
        first_at=2 if post_first else 21,
        second_at=21 if post_first else 2,
    )
    after = (await case.rows())[row.id]
    assert after.card.message_ids == (
        ("part-one",) if post_first and rollback else ("part-one", f"card-{row.id}")
    )
    assert after.card.posted is (post_first != rollback)
    status = (
        "pending" if not post_first and rollback else ("retired" if ends == "stop" else "expired")
    )
    assert after.status == status
    if not post_first and not rollback:
        assert second.outcome is proofs.Outcome.LATE_FRAGMENT
    if post_first:
        assert first.outcome is proofs.Outcome.POSTED


async def test_completed_locator_cannot_be_replaced(case: Case) -> None:
    answered = await case.answered()
    repeated = proofs.Post(answered.id, 0, f"card-{answered.id}", True, compare=compare)
    assert await case.commit(repeated, seconds=4) == proofs.Result(
        proofs.Outcome.UNCHANGED, answered
    )
    conflicting = replace(repeated, position=1, message_id="replacement")
    assert await case.commit(conflicting, seconds=5) == proofs.Result(
        proofs.Outcome.DISABLE, answered
    )
    assert await case.rows() == {answered.id: answered}


@pytest.mark.parametrize("failure_first", [False, True])
@pytest.mark.parametrize("rollback", [False, True])
async def test_enable_failure_and_stop_race(
    case: Case,
    db_committing_engine: AsyncEngine,
    failure_first: bool,
    rollback: bool,
) -> None:
    row = await case.issue_row()
    await case.post(row)
    failure, answer = proofs.EnableFailed(row.id), press(row)
    await race(
        case,
        db_committing_engine,
        failure if failure_first else answer,
        answer if failure_first else failure,
        rollback=rollback,
        first_at=2,
        second_at=3,
    )
    after = (await case.rows())[row.id]
    assert after.status == ("retired" if failure_first != rollback else "approved")
    assert after.card.posted
    await case.commit(proofs.Stop(case.subject.evidence.execution), seconds=4)
    assert (
        await case.commit(proofs.EnableAck(row.id, compare=compare), seconds=5)
    ).outcome is proofs.Outcome.DISABLE
    assert (await case.commit(case.claim(), seconds=6)).outcome is proofs.Outcome.UNCHANGED


@pytest.mark.parametrize("deny_first", [True, False])
async def test_mixed_twins_keep_individual_states(case: Case, deny_first: bool) -> None:
    older = await case.issue_row("older")
    later = await case.issue_row("later")
    await case.post(older)
    await case.post(later)
    approve, deny = press(older), press(later, proofs.Answer.DENY)
    for answer in (deny, approve) if deny_first else (approve, deny):
        assert (await case.commit(answer, seconds=3)).outcome is proofs.Outcome.ANSWERED
    claimed = await case.claimed(seconds=4)
    assert claimed.id == older.id
    await case.commit(settlement(claimed, proofs.Success("created 42")), seconds=5)
    assert (await case.rows())[later.id].receipt is None
    assert (await case.rows())[later.id].status == "denied"


async def test_denied_twin_never_borrows_receipt(case: Case) -> None:
    await case.answered("allowed")
    denied = await case.answered("denied", answer=proofs.Answer.DENY)
    claimed = await case.claimed()
    done = await case.commit(settlement(claimed, proofs.Success("created 42")), seconds=4)
    assert done.row is not None and done.row.receipt is not None
    assert done.row.receipt.text == "created 42"
    repeated = replace(
        press(denied, proofs.Answer.DENY), compare=only(proofs.Unavailable.UNKNOWN, {})
    )
    assert await case.commit(repeated, seconds=5) == proofs.Result(proofs.Outcome.UNCHANGED, denied)
    assert denied.receipt is None


async def test_denial_blocks_fresh_identical_card(case: Case) -> None:
    unused = await case.issue_row("sibling")
    await case.answered(answer=proofs.Answer.DENY)
    assert (await case.commit(case.issue("fresh"), seconds=3)).outcome is proofs.Outcome.REFUSED
    assert (await case.rows())[unused.id].status == "pending"
    other = case.another_run()
    assert (await other.commit(other.issue("fresh"), seconds=3)).outcome is proofs.Outcome.ISSUED


async def test_denial_survives_rule_change(case: Case) -> None:
    await case.answered(answer=proofs.Answer.DENY)
    assert (
        await case.commit(case.issue("standing", policy=Decision.AUTOMATIC_UNAVAILABLE), seconds=3)
    ).outcome is proofs.Outcome.REFUSED
    assert (await case.commit(case.issue("fresh"), seconds=3)).outcome is proofs.Outcome.REFUSED


async def test_independent_twins_dispatch_twice(case: Case) -> None:
    older = await case.issue_row("older")
    later = await case.answered("later", created=1)
    await case.post(older)
    await case.commit(press(older), seconds=4)
    for row in (older, later):
        claimed = await case.claimed(seconds=5)
        assert claimed.id == row.id
        assert (await case.commit(case.claim(), seconds=5)).outcome is proofs.Outcome.WAIT
        result = await case.commit(
            settlement(claimed, proofs.Success(f"created {row.id}")), seconds=6
        )
        assert result.row is not None and result.row.receipt is not None
        assert result.row.receipt.text == f"created {row.id}"
    assert (await case.commit(case.claim(), seconds=7)).outcome is proofs.Outcome.ALREADY_DONE


async def test_uncertainty_precedes_new_card(case: Case) -> None:
    first = await case.answered()
    claimed = await case.claimed()
    await case.commit(settlement(claimed, proofs.WriteResolution.LOST), seconds=4)
    assert await case.commit(case.issue("retry"), seconds=5) == proofs.Result(
        proofs.Outcome.UNCONFIRMED
    )
    assert set(await case.rows()) == {first.id}


async def test_lost_reply_blocks_approved_twin(case: Case) -> None:
    first = await case.answered()
    claimed = await case.claimed()
    twin = await case.answered("twin", created=4)
    assert claimed.id == first.id
    assert (await case.commit(case.claim(), seconds=7)).outcome is proofs.Outcome.WAIT
    await case.commit(settlement(claimed, proofs.WriteResolution.LOST), seconds=8)
    assert (await case.commit(case.claim(), seconds=9)).outcome is proofs.Outcome.UNCONFIRMED
    assert (await case.rows())[twin.id].status == "retired"


async def test_recent_posted_cards_reads_newest_matching_cards_in_one_query(
    case: Case, db_committing_engine: AsyncEngine
) -> None:
    row = await case.issue_row()
    await case.post(row)
    async with case.factory.begin() as session:
        await session.execute(
            text("""
                INSERT INTO write_proofs
                SELECT (jsonb_populate_record(proof, jsonb_build_object(
                    'id', gen_random_uuid(), 'decision_id', 'more-' || number,
                    'created_at', proof.created_at + number * interval '1 millisecond'
                ))).*
                FROM write_proofs proof CROSS JOIN generate_series(1, 1000) AS number
                WHERE proof.id = :id
                """),
            {"id": row.id},
        )
        await session.execute(
            text("""
                INSERT INTO write_proofs
                SELECT (jsonb_populate_record(proof, jsonb_build_object(
                    'id', gen_random_uuid(), 'decision_id', 'other-workspace',
                    'created_at', proof.created_at + interval '2 seconds',
                    'evidence', jsonb_set(proof.evidence, '{source,guild_id}', '"other"')
                ))).*
                FROM write_proofs proof WHERE proof.id = :id
                """),
            {"id": row.id},
        )
    queries: list[str] = []

    def record(sql: str) -> bool:
        queries.append(sql)
        return False

    async with case.factory() as session:
        with observe_sql(db_committing_engine, record):
            assert await proofs.recent_posted_cards(session, guild_ids=()) == []
        assert queries == []

        clock = fixed_clock(at(10))
        with capture_logs() as logs:
            found = await proofs.recent_posted_cards(
                session, guild_ids=(row.evidence.source.guild_id,), clock=clock
            )
        assert logs == [
            {"event": "door.approval_startup_card_limit", "count": 1000, "log_level": "warning"}
        ]

        with observe_sql(db_committing_engine, record):
            await proofs.recent_posted_cards(session)
        assert len(queries) == 1
        assert "LIMIT" in queries[0]

    assert len({card.id for card in found}) == 1000
    assert row.id not in {card.id for card in found}
    assert {card.evidence.source.guild_id for card in found} == {row.evidence.source.guild_id}
    assert [card.created_at for card in found] == sorted(
        (card.created_at for card in found), reverse=True
    )


@pytest.mark.parametrize(
    "resolution",
    [proofs.Success("created 42"), proofs.WriteResolution.REFUSED],
    ids=["success", "refusal"],
)
async def test_backwards_clock_and_late_finish(
    case: Case, resolution: proofs.Success | proofs.WriteResolution
) -> None:
    row = await case.issue_row(created=5)
    await case.post(row, seconds=1)
    answer = await case.commit(press(row), seconds=2)
    assert answer.row is not None and answer.row.answered_at == at(5)
    claimed = await case.claimed(seconds=3)
    assert claimed.claimed_at == at(5)
    loss = await case.commit(settlement(claimed, proofs.WriteResolution.LOST), seconds=4)
    assert loss.row is not None
    assert loss.row.finished_at == loss.row.unconfirmed_at == at(5)
    assert loss.row.receipt is not None and loss.row.receipt.reason == "answer_lost"
    final = await case.commit(settlement(claimed, resolution), seconds=1)
    assert final.row is not None
    assert final.row.finished_at == final.row.unconfirmed_at == at(5)


async def test_late_success_keeps_block(case: Case) -> None:
    await case.answered()
    claimed = await case.claimed()
    await case.commit(settlement(claimed, proofs.WriteResolution.LOST), seconds=4)
    late = await case.commit(settlement(claimed, proofs.Success("created 42")), seconds=8)
    assert late.row is not None and late.row.status == "done"
    assert late.row.unconfirmed_at == at(4) and late.row.finished_at == at(8)
    assert (await case.commit(case.issue("retry"), seconds=9)).outcome is proofs.Outcome.UNCONFIRMED
    assert (await case.commit(case.claim(), seconds=10)).outcome is proofs.Outcome.ALREADY_DONE


async def test_late_refusal_keeps_block(case: Case) -> None:
    await case.answered()
    claimed = await case.claimed()
    await case.commit(settlement(claimed, proofs.WriteResolution.LOST), seconds=4)
    late = await case.commit(settlement(claimed, proofs.WriteResolution.REFUSED), seconds=8)
    assert late.row is not None and late.row.status == "failed"
    assert late.row.unconfirmed_at == at(4) and late.row.finished_at == at(8)
    assert (await case.commit(case.issue("retry"), seconds=9)).outcome is proofs.Outcome.UNCONFIRMED


async def test_distinct_change_after_loss(case: Case) -> None:
    await case.answered()
    claimed = await case.claimed()
    await case.commit(settlement(claimed, proofs.WriteResolution.LOST), seconds=4)
    different = {"person": {"name": "item-b", "n": 1}}
    issued = await case.commit(replace(case.issue("distinct"), arguments=different), seconds=5)
    assert issued.row is not None
    await case.post(issued.row, seconds=6)
    await case.commit(press(issued.row), seconds=7)
    next_claim = await case.commit(case.claim(different), seconds=8)
    assert next_claim.row is not None and next_claim.row.id == issued.row.id
    assert (await case.rows())[claimed.id].status == "unconfirmed"


@pytest.mark.parametrize("policy", [Decision.AUTOMATIC_UNAVAILABLE, Decision.REFUSE])
async def test_automatic_repeat_unavailable(case: Case, policy: Decision) -> None:
    assert await case.commit(case.issue("first", policy=policy)) == proofs.Result(
        proofs.Outcome.REFUSED
    )
    assert await case.commit(case.issue("other", policy=policy)) == proofs.Result(
        proofs.Outcome.REFUSED
    )
    assert await case.rows() == {}


def test_explicit_read_approval_policy_refuses() -> None:
    # Explicit read approvals cannot be issued in this schema. Read-loss settlement
    # will need its own persisted proof kind when the approval path is available.
    assert (
        decide(
            reserved=True,
            verified=True,
            declared="read",
            denied=False,
            read_only=False,
            explicit_ask=True,
            operator_write=False,
            attended_write=True,
            automatic=False,
        )
        is Decision.REFUSE
    )


async def test_signed_ask_cap_per_origin(case: Case, db_committing_engine: AsyncEngine) -> None:
    for tool in ("first", "second", "third", "fourth"):
        subject = replace(case.subject, tool=tool)
        issued = await case.commit(replace(case.issue(tool), subject=subject))
        assert issued.outcome is proofs.Outcome.ISSUED
        if tool == "second":
            assert issued.row is not None
            await case.post(issued.row)
            await case.commit(press(issued.row, proofs.Answer.DENY), seconds=2)
    fifth = replace(case.issue("fifth"), subject=replace(case.subject, tool="fifth"))
    sixth = replace(case.issue("sixth"), subject=replace(case.subject, tool="sixth"))
    first, second = await race(
        case,
        db_committing_engine,
        fifth,
        sixth,
        rollback=False,
        first_at=3,
        second_at=3,
    )
    assert first.outcome is proofs.Outcome.ISSUED and second.outcome is proofs.Outcome.REFUSED
    assert await case.commit(fifth, seconds=4) == proofs.Result(proofs.Outcome.REPLAYED, first.row)
    assert len(await case.rows()) == 5
    async with case.factory.begin() as session:
        ordinary = await host_call_cards.create_card(
            session,
            tenant_id=case.tenant,
            origin_id=UUID(case.subject.evidence.execution.origin_id),
            requester_account_id=case.subject.account_id,
            requester_platform_user_id=case.subject.platform_user_id,
            platform="discord",
            channel_id="room",
            thread_id="thread",
            executing_agent_id=case.subject.agent_id,
            executing_ma_agent_id="agent",
            agent_name="Agent",
            tool_name="ordinary",
            args_digest="digest",
            reference={},
            expires_at=at(20),
        )
        assert ordinary is not None and ordinary.fresh
    other = case.another_run()
    assert (await other.commit(other.issue(), seconds=4)).outcome is proofs.Outcome.ISSUED


async def test_claim_commit_ack_lost(case: Case) -> None:
    row = await case.answered()

    async def commit_without_acknowledgement() -> None:
        async with case.factory() as session:
            await session.begin()
            result = await case.apply(session, case.claim(), seconds=3)
            assert result.outcome is proofs.Outcome.CLAIMED
            await session.commit()
            raise ConnectionError("claim commit acknowledgement lost")

    with pytest.raises(ConnectionError, match="claim commit acknowledgement lost"):
        await commit_without_acknowledgement()
    assert (await case.commit(case.claim(), seconds=4)).outcome is proofs.Outcome.WAIT
    await proofs.sweep(case.factory, clock=fixed_clock(at(33)))
    after = (await case.rows())[row.id]
    assert after.status == "unconfirmed" and after.receipt is not None
    assert after.receipt.reason == "abandoned"
    assert after.finished_at == after.unconfirmed_at == at(33)


@pytest.mark.parametrize(
    "error",
    [
        ProgrammingError("SELECT", None, Exception("sample database bug")),
        PermissionError("sample database bug"),
        FileNotFoundError("sample database bug"),
        OSError("sample database bug"),
    ],
    ids=["sql-programming", "permission", "missing-file", "unclassified-os-error"],
)
async def test_sweep_propagates_candidate_errors(case: Case, error: Exception) -> None:
    pending = await case.issue_row()

    async def clock(session: AsyncSession) -> datetime:
        if session.in_transaction():
            raise error
        return at(20)

    with pytest.raises(type(error), match="sample database bug") as raised:
        await proofs.sweep(case.factory, clock=clock)
    assert raised.value is error
    assert await case.rows() == {pending.id: pending}


async def test_sweep_waits_for_tenant_before_locking_a_claim(case: Case) -> None:
    await case.answered()
    claimed = await case.claimed()
    samples = 0

    async def clock(_session: AsyncSession) -> datetime:
        nonlocal samples
        samples += 1
        if samples == 2:
            async with case.factory.begin() as other:
                statement = (
                    select(Tenant.id).where(Tenant.id == case.tenant).with_for_update(nowait=True)
                )
                with pytest.raises(DBAPIError) as busy:
                    async with other.begin_nested():
                        await other.execute(statement)
                assert busy.value.orig.sqlstate == "55P03"
        return at(33)

    await proofs.sweep(case.factory, clock=clock)
    assert (await case.rows())[claimed.id].status == "unconfirmed"


@pytest.mark.parametrize("sweep_first", [True, False])
@pytest.mark.parametrize("rollback", [True, False])
async def test_sweep_and_settlement_commit_or_rollback(
    case: Case,
    db_committing_engine: AsyncEngine,
    sweep_first: bool,
    rollback: bool,
) -> None:
    await case.answered()
    original = await case.claimed()
    twin = await case.answered("twin", timeout=60, created=4)
    # Before the abandonment deadline an otherwise unresolved claim and its sibling stay live.
    await proofs.sweep(case.factory, clock=fixed_clock(at(32)))
    assert (await case.rows())[original.id].status == "claimed"
    assert (await case.rows())[twin.id].status == "approved"

    abandoned = settlement(original, proofs.WriteResolution.ABANDONED)
    success = settlement(original, proofs.Success("created 42"))
    await race(
        case,
        db_committing_engine,
        abandoned if sweep_first else success,
        success if sweep_first else abandoned,
        rollback=rollback,
        first_at=33,
        second_at=34,
    )
    states = await case.rows()
    abandonment_won = sweep_first != rollback
    assert states[twin.id].status == ("retired" if abandonment_won else "approved")
    assert states[original.id].unconfirmed_at == (
        (at(33) if sweep_first else at(34)) if abandonment_won else None
    )
    assert states[original.id].status == ("unconfirmed" if not sweep_first and rollback else "done")


@pytest.mark.parametrize("expires", ["arrival", "proof"])
async def test_locked_lease_expires_before_mutation(case: Case, expires: str) -> None:
    row = await case.answered()
    expired = replace(LIVE, lease_expires_at=at(10))
    execution = expired if expires == "arrival" else LIVE
    candidate = expired if expires == "proof" else LIVE
    arrival = replace(case.claim(), compare=only(execution, {row.id: candidate}))
    result = await case.commit(arrival, seconds=10)
    if expires == "arrival":
        assert result.outcome is proofs.Outcome.REFUSED
    else:
        assert result.outcome is proofs.Outcome.UNCHANGED
    state = (await case.rows())[row.id]
    assert state.status == "retired" and state.claimed_at is None


@pytest.mark.parametrize(
    ("hold", "origin", "pressed", "deadline", "outcome"),
    [
        (60, 180, 19, 60, proofs.Outcome.ANSWERED),
        (600, 600, 19, 295, proofs.Outcome.ANSWERED),
        (600, 45, 19, 45, proofs.Outcome.ANSWERED),
        (60, 180, 20, 20, proofs.Outcome.EXPIRED),
    ],
    ids=["requested", "recovery-margin", "origin", "late-press"],
)
async def test_press_holds_only_a_timely_approval_within_its_bounds(
    case: Case, hold: int, origin: int, pressed: int, deadline: int, outcome: proofs.Outcome
) -> None:
    row = await case.issue_row()
    await case.post(row)
    authority = proofs.Live(at(origin), at(180))
    result = await case.commit(
        replace(
            press(row),
            hold_until=at(hold),
            compare=only(authority, {row.id: authority}),
        ),
        seconds=pressed,
    )
    assert result.outcome is outcome
    assert result.row is not None and result.row.expires_at == at(deadline)
    assert result.row.status == ("expired" if outcome is proofs.Outcome.EXPIRED else "approved")
    assert result.row.answered_at == (None if outcome is proofs.Outcome.EXPIRED else at(pressed))


@pytest.mark.parametrize(
    ("authority", "checked", "outcome", "status"),
    [
        (LIVE, 10, proofs.Outcome.UNCHANGED, "approved"),
        (LIVE, 20, proofs.Outcome.EXPIRED, "expired"),
        (proofs.Unavailable.INVALIDATED, 10, proofs.Outcome.RETIRED, "retired"),
        (proofs.Unavailable.UNKNOWN, 10, proofs.Outcome.REFUSED, "approved"),
    ],
    ids=["live", "expired", "retired", "unreadable"],
)
async def test_check_approved_requires_current_readable_authority(
    case: Case,
    authority: proofs.Authority,
    checked: int,
    outcome: proofs.Outcome,
    status: str,
) -> None:
    row = await case.answered()
    result = await case.commit(
        proofs.CheckApproved(row.id, compare=only(LIVE, {row.id: authority})),
        seconds=checked,
    )
    assert result.outcome is outcome
    stored = (await case.rows())[row.id]
    assert result.row == (None if outcome is proofs.Outcome.REFUSED else stored)
    assert stored.status == status
    if status in ("expired", "retired"):
        repeated = await case.commit(
            proofs.CheckApproved(row.id, compare=compare), seconds=checked + 1
        )
        assert repeated == proofs.Result(proofs.Outcome.REFUSED)
        assert (await case.rows())[row.id] == stored


async def test_startup_recovery_keeps_a_claim_committed_after_the_card_read(case: Case) -> None:
    approved = await case.answered()
    claimed = await case.claimed()
    async with case.factory.begin() as db:
        result = await proofs.recover_approved(db, approved, clock=fixed_clock(at(21)))
    assert result.outcome is proofs.Outcome.UNCHANGED
    assert result.row == claimed
    assert (await case.rows())[approved.id] == claimed


async def test_invalid_or_unknown_proof_check_cannot_consume(case: Case) -> None:
    row = await case.answered()
    arrival = replace(case.claim(), compare=only(LIVE, {}))
    assert (await case.commit(arrival, seconds=4)).outcome is proofs.Outcome.PROOF_UNVERIFIED
    assert await case.rows() == {row.id: row}


async def test_blocked_claim_retires_different_attempt_and_pending_rows(case: Case) -> None:
    await case.answered()
    claimed = await case.claimed()
    pending = await case.issue_row("pending")
    sibling = await case.answered("sibling")
    # Seed a valid historic block to exercise the cleanup of peers already present
    # when an arrival sees it. The uncertainty writer normally retires them itself.
    async with case.factory.begin() as session:
        evidence = sibling.evidence.model_dump(mode="json")
        evidence["execution"]["attempt_digest"] = "B" * 42 + "A"
        await session.execute(
            update(WriteProof).where(WriteProof.id == sibling.id).values(evidence=evidence)
        )
        await session.execute(
            update(WriteProof)
            .where(WriteProof.id == claimed.id)
            .values(
                status="unconfirmed",
                finished_at=at(10),
                unconfirmed_at=at(10),
                receipt={"reason": "abandoned"},
            )
        )
    assert (await case.commit(case.claim(), seconds=11)).outcome is proofs.Outcome.UNCONFIRMED
    rows = await case.rows()
    assert rows[pending.id].status == rows[sibling.id].status == "retired"


async def test_ask_capacity_uses_run_index_on_representative_history(
    case: Case, record_property
) -> None:
    await case.issue_row()
    async with case.factory.begin() as session:
        await session.execute(
            text("""
            INSERT INTO write_proofs
                (id, tenant_id, account_id, platform_user_id, agent_id, run_id, decision_id,
                 server, tool, arguments, evidence, card, status, created_at, expires_at)
            SELECT gen_random_uuid(), tenant_id, account_id, platform_user_id, agent_id,
                   gen_random_uuid(), decision_id, server, tool, arguments, evidence, card,
                   status, created_at, expires_at
            FROM write_proofs CROSS JOIN generate_series(1, 12000)
            WHERE run_id = :run
        """),
            {"run": case.run},
        )
        await session.execute(text("ANALYZE write_proofs"))
        plan = list(
            await session.scalars(
                text("""
            EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
            SELECT count(*) FROM write_proofs
            WHERE tenant_id = :tenant AND run_id = :run
              AND evidence #>> '{execution,origin_id}' = :origin
              AND status IN ('pending', 'denied')
        """),
                {
                    "tenant": case.tenant,
                    "run": case.run,
                    "origin": case.subject.evidence.execution.origin_id,
                },
            )
        )
    record_property("ask_capacity_plan", "\n".join(plan))
    assert any("Index Cond:" in line and "tenant_id" in line and "run_id" in line for line in plan)


@pytest.mark.parametrize(
    ("case_name", "outcome"),
    [
        ("next", proofs.Outcome.POST_READY),
        ("wrong position", proofs.Outcome.DISABLE),
        ("already posted", proofs.Outcome.DISABLE),
        ("unknown", proofs.Outcome.DISABLE),
        ("invalidated", proofs.Outcome.RETIRED),
        ("expired", proofs.Outcome.EXPIRED),
    ],
)
async def test_before_post_checks_authority_and_fragment_position(
    case: Case, case_name: str, outcome: proofs.Outcome
) -> None:
    row = await case.issue_row()
    complete = case_name == "already posted"
    fragment = await case.commit(proofs.Post(row.id, 0, "part-one", complete, compare=compare))
    authority = {
        "unknown": only(proofs.Unavailable.UNKNOWN, {}),
        "invalidated": only(LIVE, {row.id: proofs.Unavailable.INVALIDATED}),
    }.get(case_name, compare)
    result = await case.commit(
        proofs.BeforePost(row.id, 0 if case_name == "wrong position" else 1, compare=authority),
        seconds=21 if case_name == "expired" else 2,
    )
    assert result.outcome is outcome
    assert result.row is not None and fragment.row is not None
    assert result.row.card == fragment.row.card
    assert result.row.status == {
        "invalidated": "retired",
        "expired": "expired",
    }.get(case_name, "pending")


async def test_post_failure_and_unknown_authority_cannot_enable(case: Case) -> None:
    row = await case.issue_row()
    unknown = only(proofs.Unavailable.UNKNOWN, {})
    result = await case.commit(proofs.Post(row.id, 0, "part-one", True, compare=unknown))
    assert result.outcome is proofs.Outcome.DISABLE
    failed = await case.commit(proofs.PostFailed(row.id), seconds=1)
    assert failed.outcome is proofs.Outcome.RETIRED
    assert failed.row is not None
    assert failed.row.card.message_ids == ("part-one",)
    assert not failed.row.card.posted


async def test_prior_human_write_cannot_be_repeated_automatically(case: Case) -> None:
    await case.answered()
    claimed = await case.claimed()
    await case.commit(settlement(claimed, proofs.Success("created 42")), seconds=4)
    assert (
        await case.commit(case.issue("standing", policy=Decision.AUTOMATIC_UNAVAILABLE), seconds=5)
    ).outcome is proofs.Outcome.REFUSED
    assert set(await case.rows()) == {claimed.id}


async def test_explicit_read_waits_for_supported_path(case: Case) -> None:
    read = replace(case.issue(policy=Decision.READ), arguments=None)
    assert await case.commit(read) == proofs.Result(proofs.Outcome.REFUSED)
    assert await case.rows() == {}


async def test_exact_native_decision_refuses_different_immutable_inputs(case: Case) -> None:
    original = await case.issue_row()
    changed = replace(case.issue(), arguments={"person": {"name": "item-b", "n": 1}})
    assert await case.commit(changed, seconds=4) == proofs.Result(proofs.Outcome.REFUSED)
    wrong_run = replace(case, run=uuid4())
    assert await wrong_run.commit(case.issue(), seconds=4) == proofs.Result(proofs.Outcome.REFUSED)
    other_origin = case.another_run().subject.evidence.execution.origin_id
    evidence = case.subject.evidence
    execution = evidence.execution.model_copy(update={"origin_id": other_origin})
    subject = replace(case.subject, evidence=evidence.model_copy(update={"execution": execution}))
    fresh = replace(case.issue("new"), subject=subject)
    assert await case.commit(fresh, seconds=4) == proofs.Result(proofs.Outcome.REFUSED)
    assert await case.rows() == {original.id: original}


@pytest.mark.parametrize(
    "writer",
    [
        "issue",
        "post",
        "post_failure",
        "enable_ack",
        "enable_failure",
        "press",
        "confirm_failure",
        "claim",
        "stop",
        "expiry",
        "settlement",
        "abandonment",
    ],
)
@pytest.mark.parametrize("route", ["account", "principal"])
@pytest.mark.parametrize("order", ["erase_first", "writer_commit", "writer_rollback"])
async def test_principal_purge_fences_proof_writers(
    case: Case,
    db_committing_engine: AsyncEngine,
    route: str,
    writer: str,
    order: str,
) -> None:
    subject = case.subject
    principal_id = UUID(subject.evidence.source.principal_id)
    row = await case.issue_row()
    await case.post(row)
    if writer in ("claim", "settlement", "abandonment"):
        await case.commit(press(row), seconds=2)
    if writer in ("settlement", "abandonment"):
        row = await case.claimed()

    other = await make_neighbor(case)
    neighbor = await other.issue_row()
    when = 4
    match writer:
        case "issue":
            mutation = case.issue("second")
        case "post":
            # Use an intermediate locator on a different native decision.
            row = await case.issue_row("fragment")
            mutation = proofs.Post(row.id, 0, "part-one", False, compare=compare)
        case "post_failure":
            mutation = proofs.PostFailed(row.id)
        case "enable_ack":
            mutation = proofs.EnableAck(row.id, compare=compare)
        case "enable_failure":
            mutation = proofs.EnableFailed(row.id)
        case "press":
            mutation = press(row)
        case "confirm_failure":
            mutation = proofs.ConfirmFailed(row.id)
        case "claim":
            mutation = case.claim()
        case "stop":
            mutation = proofs.Stop(subject.evidence.execution)
        case "expiry":
            mutation = proofs.Expire(row.id)
            when = 20
        case "settlement":
            mutation = settlement(row, proofs.Success("created 42"))
        case "abandonment":
            mutation = settlement(row, proofs.WriteResolution.ABANDONED)
            when = 33
        case _:
            pytest.fail(f"unhandled writer {writer}")

    async def erase() -> int:
        if route == "account":
            return (
                await purge_account(
                    doors=(), confirmation=None, sm=case.factory, account_id=subject.account_id
                )
            ).db.write_proofs
        return (
            await purge_principal(
                doors=(), sm=case.factory, principal_id=principal_id, kind="platform"
            )
        ).db.write_proofs

    def writer_fence(statement: str) -> bool:
        if route == "account":
            return statement.startswith("SELECT pg_advisory_xact_lock_shared(")
        return "FROM platform_principals" in statement and "FOR SHARE" in statement

    def deletion_fence(statement: str) -> bool:
        if route == "account":
            return statement.startswith("SELECT pg_advisory_xact_lock(")
        return "FROM platform_principals" in statement and "FOR UPDATE" in statement

    erased_outcome = proofs.Outcome.UNCHANGED if writer == "stop" else proofs.Outcome.REFUSED
    if order == "erase_first":
        async with asyncio.timeout(4), asyncio.TaskGroup() as tasks, case.factory() as holder:
            await holder.begin()
            await holder.execute(
                select(WriteProof.id).where(WriteProof.id == row.id).with_for_update()
            )
            with observe_sql(
                db_committing_engine, lambda sql: sql.startswith("DELETE FROM write_proofs")
            ) as deleting:
                purged = tasks.create_task(erase())
                await deleting.wait()
            with observe_sql(db_committing_engine, writer_fence) as waiting:
                stale = tasks.create_task(case.commit(mutation, seconds=when))
                await waiting.wait()
                await holder.rollback()
        assert stale.result() == proofs.Result(erased_outcome)
        assert purged.result() == (2 if writer == "post" else 1)
    else:
        async with asyncio.timeout(4), asyncio.TaskGroup() as tasks, case.factory() as holder:
            await holder.begin()
            result = await case.apply(holder, mutation, seconds=when)
            assert result.outcome is not proofs.Outcome.REFUSED
            with observe_sql(db_committing_engine, deletion_fence) as waiting:
                purged = tasks.create_task(erase())
                await waiting.wait()
                if order == "writer_commit":
                    await holder.commit()
                else:
                    await holder.rollback()
        expected = 2 if writer == "post" else 1
        if order == "writer_commit":
            expected += int(writer == "issue")
        assert purged.result() == expected
        assert await case.commit(mutation, seconds=when) == proofs.Result(erased_outcome)
    assert await case.rows() == {}
    assert await other.rows() == {neighbor.id: neighbor}


async def make_neighbor(case: Case) -> Case:
    other = case.another_run()
    async with case.factory.begin() as session:
        tenant = await get_tenant(session, case.tenant)
        assert tenant is not None
        principal = await make_platform_principal(
            session, platform="discord", external_id="neighbor", tenant=tenant
        )
    evidence = other.subject.evidence
    source = evidence.source.model_copy(update={"principal_id": str(principal.id)})
    return replace(
        other,
        tenant=principal.tenant_id,
        run=run_id(
            principal.tenant_id,
            source.guild_id,
            source.parent_channel_id,
            source.thread_id,
            source.message_id,
        ),
        subject=replace(
            other.subject,
            platform_user_id=principal.external_id,
            account_id=principal.account_id,
            evidence=evidence.model_copy(update={"source": source}),
        ),
    )


async def test_done_survives_provider_failure(case: Case) -> None:
    await case.answered()
    claimed = await case.claimed()
    original = settlement(claimed, proofs.Success("created 42"))
    for mismatch in (
        replace(original, claimed_at=at(2)),
        replace(original, attempt_digest="B" * 42 + "A"),
    ):
        assert await case.commit(mismatch, seconds=4) == proofs.Result(proofs.Outcome.UNCHANGED)
        assert await case.rows() == {claimed.id: claimed}
    done = await case.commit(original, seconds=5)
    assert done.row is not None
    assert await case.commit(
        settlement(claimed, proofs.WriteResolution.REFUSED), seconds=6
    ) == proofs.Result(proofs.Outcome.UNCHANGED)
    assert await case.commit(proofs.ConfirmFailed(claimed.id), seconds=7) == proofs.Result(
        proofs.Outcome.UNCHANGED
    )
    assert (await case.rows())[claimed.id] == done.row


@pytest.mark.parametrize("lost", [False, True])
async def test_suppression_requires_a_claim_that_has_not_lost_its_answer(
    case: Case, lost: bool
) -> None:
    await case.answered()
    claimed = await case.claimed()
    suppressed = settlement(claimed, proofs.WriteResolution.SUPPRESSED)
    if lost:
        before = await case.commit(settlement(claimed, proofs.WriteResolution.LOST), seconds=4)
        assert await case.commit(suppressed, seconds=5) == proofs.Result(proofs.Outcome.UNCHANGED)
        assert await case.rows() == {claimed.id: before.row}
    else:
        result = await case.commit(suppressed, seconds=5)
        assert result.outcome == proofs.Outcome.SETTLED
        assert result.row is not None
        assert (result.row.status, result.row.unconfirmed_at) == ("failed", None)
        assert result.row.receipt is not None and result.row.receipt.reason == "not_sent"
        assert await case.rows() == {claimed.id: result.row}


@pytest.mark.parametrize("settlement_commits", [True, False])
async def test_real_sweep_rechecks_claim_after_settlement(
    case: Case,
    db_committing_engine: AsyncEngine,
    settlement_commits: bool,
) -> None:
    await case.answered()
    claimed = await case.claimed()
    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks, case.factory() as settlement_tx:
        await settlement_tx.begin()
        await case.apply(
            settlement_tx, settlement(claimed, proofs.Success("created 42")), seconds=33
        )
        with observe_sql(db_committing_engine, tenant_lock) as waiting:
            tasks.create_task(proofs.sweep(case.factory, clock=fixed_clock(at(34))))
            await waiting.wait()
            if settlement_commits:
                await settlement_tx.commit()
            else:
                await settlement_tx.rollback()
    after = (await case.rows())[claimed.id]
    assert (after.status, after.finished_at, after.unconfirmed_at) == (
        ("done", at(33), None) if settlement_commits else ("unconfirmed", at(34), at(34))
    )


@pytest.mark.parametrize("route", ["account", "principal"])
@pytest.mark.parametrize("maintenance", ["sweep", "unused"])
async def test_purge_wins_against_maintenance_discovered_before_deletion(
    case: Case,
    db_committing_engine: AsyncEngine,
    route: str,
    maintenance: str,
) -> None:
    if maintenance == "sweep":
        await case.answered()
        row = await case.claimed()
    else:
        row = await case.issue_row()

    async def erase():
        if route == "account":
            return await purge_account(
                doors=(), confirmation=None, sm=case.factory, account_id=case.subject.account_id
            )
        return await purge_principal(
            doors=(),
            sm=case.factory,
            principal_id=UUID(case.subject.evidence.source.principal_id),
            kind="platform",
        )

    async def maintain() -> None:
        await proofs.sweep(case.factory, clock=fixed_clock(at(33)))

    def waiting_for_purge(statement: str) -> bool:
        if route == "account":
            return statement.startswith("SELECT pg_advisory_xact_lock_shared(")
        return "FROM platform_principals" in statement and "FOR SHARE" in statement

    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks, case.factory() as holder:
        await holder.begin()
        await holder.execute(select(WriteProof.id).where(WriteProof.id == row.id).with_for_update())
        with observe_sql(
            db_committing_engine, lambda sql: sql.startswith("DELETE FROM write_proofs")
        ) as deleting:
            purged = tasks.create_task(erase())
            await deleting.wait()
        with observe_sql(db_committing_engine, waiting_for_purge) as waiting:
            tasks.create_task(maintain())
            await waiting.wait()
            await holder.rollback()
    assert purged.result().db.write_proofs == 1
    assert await case.rows() == {}


@pytest.mark.parametrize("private", [True, False])
async def test_press_must_come_from_the_rows_own_place(case: Case, private: bool) -> None:
    if private:
        evidence = case.subject.evidence
        source = evidence.source.model_copy(update={"thread_id": "dm:chat"})
        case = replace(
            case,
            subject=replace(case.subject, evidence=evidence.model_copy(update={"source": source})),
            run=run_id(case.tenant, "workspace", "room", "dm:chat", "message"),
        )
    row = await case.issue_row()
    assert row.evidence.source.private is private
    await case.post(row)
    in_room = press(row)
    in_chat = replace(in_room, guild=None, thread="room")
    genuine, other_kind = (in_chat, in_room) if private else (in_room, in_chat)
    for forged in (
        other_kind,
        replace(genuine, requester="another"),
        replace(genuine, thread="another"),
        replace(genuine, message="another"),
        replace(genuine, guild="workspace" if private else None),
        replace(genuine, guild="None"),
        replace(genuine, enabled_control=False),
        replace(genuine, thread="dm:chat"),
    ):
        assert (await case.commit(forged, seconds=2)).outcome is proofs.Outcome.REFUSED
    assert (await case.rows())[row.id].status == "pending"
    assert (await case.commit(genuine, seconds=2)).outcome is proofs.Outcome.ANSWERED
