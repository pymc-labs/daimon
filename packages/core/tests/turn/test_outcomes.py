"""Content-free outcomes are once-only and never put database I/O on a turn."""

import asyncio
import uuid
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import ModuleType

import pytest
from anthropic.types.beta.sessions import BetaManagedAgentsSpanModelRequestEndEvent
from daimon.core._models import ThreadSession, TurnOutcome
from daimon.core.stores.thread_session_lineage import mark_superseded
from daimon.core.stores.thread_sessions import create_thread_session, mark_dead
from daimon.core.stores.turn_outcomes import OutcomeRecord, list_for_tenant, record
from daimon.core.turn.outcomes import TurnObservation, drain_outcomes, observe_turn, record_refusal
from daimon.core.turn.termination import TerminationReason
from daimon.core.usage_compat import event_observation
from daimon.testing.factories import make_account, make_tenant
from mux.contracts.usage import UsageObservation
from mux.testing.drivers.anthropic.ma_models import ma_model_usage
from sqlalchemy import insert, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from ..conftest import wait_for_origin_lock


@pytest.mark.parametrize("platform", ["discord", "slack", "teams", "scheduler", "headless"])
async def test_refusal_written_once_and_no_content_columns(
    db_session: AsyncSession, db_engine: AsyncEngine, platform: str
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    with observe_turn(
        sm, tenant_id=tenant.id, platform=platform, channel_id="channel", thread_id="thread"
    ):
        record_refusal(
            sm,
            tenant_id=tenant.id,
            platform=platform,
            channel_id="channel",
            reason=TerminationReason.ADMISSION_CAP_EXCEEDED,
        )
    await drain_outcomes()
    async with sm() as session:
        rows = await list_for_tenant(session, tenant.id)
    assert len(rows) == 1 and rows[0].reason == TerminationReason.ADMISSION_CAP_EXCEEDED
    assert rows[0].model_calls == 0 and rows[0].input_tokens == 0
    assert rows[0].cost_usd == 0 and rows[0].billing_posture == "none"
    async with sm() as session, session.begin():
        await record(session, rows[0])
    async with sm() as session:
        assert len(await list_for_tenant(session, tenant.id)) == 1
    assert set(asdict(rows[0])) == set(TurnOutcome.__table__.columns.keys())
    assert not {"content", "message", "prompt", "response", "error_message", "tool_input"} & set(
        TurnOutcome.__table__.columns.keys()
    )


async def test_database_failure_is_logged_without_error_message_and_turn_does_not_wait(
    db_session: AsyncSession, db_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    import daimon.core.turn.outcomes as outcomes

    tenant = await make_tenant(db_session)
    await db_session.commit()
    started, release = asyncio.Event(), asyncio.Event()

    async def failing_record(*args, **kwargs):
        started.set()
        await release.wait()
        raise RuntimeError("PRIVATE VALUE MUST NOT BE LOGGED")

    monkeypatch.setattr(outcomes, "record", failing_record)
    observation = TurnObservation(async_sessionmaker(db_engine), tenant.id, "discord")
    with capture_logs() as logs:
        observation.finish(reason=TerminationReason.COMPLETED)
        # finish returned while the DB operation has not even started.
        assert not started.is_set()
        await asyncio.wait_for(started.wait(), timeout=2)
        release.set()
        await drain_outcomes()
    assert any(log["event"] == "turn.outcome_write_failed" for log in logs)
    assert "PRIVATE VALUE" not in str(logs)


@pytest.mark.parametrize("blocked_write", ["outcome_insert", "last_turn_at"])
async def test_ceiling_outcome_replays_once_after_a_lock_timeout(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    blocked_write: str,
) -> None:
    import daimon.core.turn.outcomes as outcomes

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session)
        mapping = ThreadSession(
            tenant_id=tenant.id, platform="discord", thread_id="thread", ma_session_id="session"
        )
        session.add(mapping)
    observation = TurnObservation(sm, tenant.id, "discord", session_id="session")
    attempts: list[OutcomeRecord] = []
    lock_failures: list[str | None] = []
    monkeypatch.setattr(outcomes, "_WRITE_LOCK_TIMEOUT_MS", 1)

    async with sm() as blocker, asyncio.timeout(30):
        if blocked_write == "outcome_insert":
            # An uncommitted outcome with the same ID makes the unique-index check wait.
            await blocker.execute(
                insert(TurnOutcome).values(
                    id=observation.id,
                    tenant_id=tenant.id,
                    platform="discord",
                    origin="chat",
                    reason=TerminationReason.CEILING,
                    started_at=observation.started_at,
                    ended_at=observation.started_at,
                    duration_ms=0,
                    recovered=False,
                    release="test",
                    usage_refs=[],
                )
            )
        else:
            await blocker.execute(
                select(ThreadSession.id).where(ThreadSession.id == mapping.id).with_for_update()
            )

        async def record_then_release(session: AsyncSession, outcome: OutcomeRecord) -> None:
            attempts.append(outcome)
            # PostgreSQL cancels the blocked statement. Release only after the actual
            # lock error, so the first attempt can never win the race with this test.
            try:
                await record(session, outcome)
            except DBAPIError as exc:
                lock_failures.append(getattr(exc.orig, "sqlstate", None))
                await blocker.rollback()
                raise

        monkeypatch.setattr(outcomes, "record", record_then_release)
        observation.finish(reason=TerminationReason.CEILING)
        await drain_outcomes()

    assert lock_failures == ["55P03"]
    assert len(attempts) == 2 and attempts[0] is attempts[1]
    outcome = attempts[0]
    assert outcome.reason == TerminationReason.CEILING
    async with sm.begin() as session:
        assert await list_for_tenant(session, tenant.id) == [outcome]
        # A committed ID is already recorded, even if a duplicate arrives with a
        # different end time. The retention clock must still describe the saved turn.
        await record(session, replace(outcome, ended_at=outcome.ended_at + timedelta(days=1)))
        assert await list_for_tenant(session, tenant.id) == [outcome]
        assert (
            await session.scalar(
                select(ThreadSession.last_turn_at).where(ThreadSession.id == mapping.id)
            )
            == outcome.ended_at
        )


async def test_delayed_retirement_keeps_a_superseded_mapping(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        original = await create_thread_session(
            session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread",
            account_id=account.id,
            ma_session_id="original",
        )

    async with sm() as blocker, sm() as writer, asyncio.timeout(30):
        await blocker.execute(
            select(ThreadSession.id).where(ThreadSession.id == original.id).with_for_update()
        )
        blocker_pid = (await blocker.execute(text("SELECT pg_backend_pid()"))).scalar_one()
        writer_pid = (await writer.execute(text("SELECT pg_backend_pid()"))).scalar_one()
        retirement = asyncio.create_task(mark_dead(writer, id=original.id))
        try:
            await wait_for_origin_lock(sm, blocker=blocker_pid, waiter=writer_pid)
            successor = await create_thread_session(
                blocker,
                tenant_id=tenant.id,
                platform="discord",
                thread_id="thread",
                account_id=account.id,
                ma_session_id="successor",
                predecessor_id=original.id,
            )
            await mark_superseded(blocker, id=original.id, replaced_by_id=successor.id)
            await blocker.commit()
            await retirement
            await writer.commit()
        finally:
            if not retirement.done():
                retirement.cancel()
                await asyncio.gather(retirement, return_exceptions=True)

    async with sm() as session:
        prior = await session.get(ThreadSession, original.id)
        current = await session.get(ThreadSession, successor.id)
        assert prior is not None and prior.status == "superseded"
        assert prior.replaced_by_id == successor.id
        assert current is not None and current.status == "live"


async def test_error_between_pipeline_stages_is_recorded(
    db_session: AsyncSession, db_engine: AsyncEngine
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(db_engine)
    with (
        pytest.raises(ValueError),
        observe_turn(sm, tenant_id=tenant.id, platform="slack", origin="handoff"),
    ):
        raise ValueError("unpersisted message")
    await drain_outcomes()
    async with sm() as session:
        rows = await list_for_tenant(session, tenant.id)
    assert len(rows) == 1
    assert rows[0].reason == TerminationReason.UNKNOWN
    assert rows[0].error_class == "ValueError" and rows[0].origin == "handoff"
    assert "unpersisted" not in str(rows[0])


async def test_writer_timeout_and_queue_pressure_do_not_hold_turns(
    db_session: AsyncSession, db_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    import daimon.core.turn.outcomes as outcomes

    tenant = await make_tenant(db_session)
    await db_session.commit()
    started = asyncio.Event()

    async def hung_record(*args, **kwargs):
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(outcomes, "record", hung_record)
    monkeypatch.setattr(outcomes, "_WRITE_TIMEOUT_S", 0.05)
    monkeypatch.setattr(outcomes, "_MAX_PENDING", 1)
    sm = async_sessionmaker(db_engine)
    with capture_logs() as logs:
        TurnObservation(sm, tenant.id, "discord").finish()
        TurnObservation(sm, tenant.id, "slack").finish()
        await asyncio.wait_for(drain_outcomes(), timeout=2)
    assert started.is_set()
    assert any(log["event"] == "turn.outcome_queue_full" for log in logs)
    assert any(log.get("error_class") == "TimeoutError" for log in logs)


def test_model_and_migration_reason_constraints_match_the_enum() -> None:
    import ast
    import re
    from pathlib import Path

    from sqlalchemy import CheckConstraint

    expected = {reason.value for reason in TerminationReason}
    model = next(
        c
        for c in TurnOutcome.__table__.constraints
        if isinstance(c, CheckConstraint) and c.name == "ck_turn_outcomes_reason"
    )
    assert set(re.findall(r"'([^']+)'", str(model.sqltext))) == expected
    migration = Path(__file__).parents[2] / "alembic/versions/0029_sys081_turn_outcomes.py"
    tree = ast.parse(migration.read_text())
    checks = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "CheckConstraint"
        and any(
            kw.arg == "name" and ast.literal_eval(kw.value) == "ck_turn_outcomes_reason"
            for kw in node.keywords
        )
    ]
    assert len(checks) == 1
    created = set(re.findall(r"'([^']+)'", ast.literal_eval(checks[0].args[0])))
    latest = _migration("0121_refused_turn_outcome.py").OUTCOME_REASONS
    assert created < expected, "0029 created the constraint with a subset of today's reasons"
    assert set(latest) == expected, "the latest migration that widens the constraint matches"


def _migration(name: str) -> ModuleType:
    import importlib.util
    from pathlib import Path

    path = Path(__file__).parents[2] / "alembic/versions" / name
    spec = importlib.util.spec_from_file_location(f"migration_{path.stem}", path)
    assert spec and spec.loader, f"cannot load {path}"
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _call(tenant_id: uuid.UUID, event_id: str) -> UsageObservation:
    return event_observation(
        BetaManagedAgentsSpanModelRequestEndEvent(
            id=event_id,
            type="span.model_request_end",
            is_error=False,
            model_request_start_id="start",
            processed_at=datetime(2026, 9, 29, tzinfo=UTC),
            model_usage=ma_model_usage(input_tokens=1000, output_tokens=500),
        ),
        session_id="session",
        model_id="claude-sonnet-4-6",
        tenant_id=str(tenant_id),
    )


def test_billed_cost_is_the_marked_up_sum_of_the_turns_calls() -> None:
    tenant_id = uuid.uuid4()
    turn = TurnObservation(async_sessionmaker(), tenant_id, "web", session_id="session")
    assert turn.billed_cost(Decimal(2)) is None, "no call metered, no cost to show"
    turn.note_usage(_call(tenant_id, "a"), metered=True)
    turn.note_usage(_call(tenant_id, "b"), metered=True)
    assert turn.billed_cost(Decimal(2)) == Decimal("0.042000"), (
        "two calls at $0.0105 each, times the markup of 2"
    )
    turn.note_usage(_call(tenant_id, "c").model_copy(update={"output_tokens": None}))
    assert turn.billed_cost(Decimal(2)) is None, "one unpriced call makes the total unknown"


@pytest.mark.parametrize(
    ("kwargs", "logged", "failed"),
    [
        ({"reason": TerminationReason.COMPLETED}, True, False),
        ({"reason": TerminationReason.CEILING}, True, True),
        ({"reason": TerminationReason.COMPLETED, "fallback": True}, False, False),
    ],
)
async def test_turn_finished_logs_every_answered_turn_but_not_fallback_finishes(
    kwargs: dict[str, object], logged: bool, failed: bool
) -> None:
    """`turn.finished` is the denominator of the failure rate, so it follows the
    `turn.user_failure` gate (not a fallback finish) without its failure condition."""
    # No database: the background outcome write fails and logs, which this test ignores.
    observation = TurnObservation(
        async_sessionmaker(), uuid.uuid4(), "discord", agent_id="agent", is_dm=True
    )
    with capture_logs() as logs:
        observation.finish(**kwargs)  # pyright: ignore[reportArgumentType]
    await drain_outcomes()
    finished = [e for e in logs if e["event"] == "turn.finished"]
    assert bool(finished) == logged, "turn.finished follows the user-failure gate"
    if logged:
        assert finished[0]["failed"] is failed, "failed mirrors the user-visible failures"
        assert finished[0]["is_dm"] is True and finished[0]["agent_id"] == "agent", (
            "is_dm and agent_id ride on the line"
        )
    assert bool([e for e in logs if e["event"] == "turn.user_failure"]) == failed, (
        "only a failed answer logs turn.user_failure"
    )
