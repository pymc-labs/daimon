"""Ops events: what is stored, how it is grouped into issues, and who can see it.

An issue is the events of one fingerprint. These tests keep to the rules that must hold:
a workspace never reads another's events, repeats coalesce into one row, nothing but a
closed vocabulary is stored, a resolved issue comes back when it recurs, and retention and a
person's purge remove the rows.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from daimon.core import ops_events
from daimon.core._models import ErasedAccount, Tenant
from daimon.core._models import OpsEvent as OpsEventModel
from daimon.core.dm_failures import report_dm_issue
from daimon.core.ops_catalog import clean_note, clean_reason, fingerprint_of
from daimon.core.ops_events import (
    OpsEvent,
    drain_ops_events,
    record_of,
    record_ops_counts,
    report_ops_event,
)
from daimon.core.ops_events_sweep import sweep_ops_events
from daimon.core.ops_overview import (
    attention_of,
    parse_window,
    state_of,
    status_of,
)
from daimon.core.stores import ops_events as store
from daimon.core.stores.domain import OpsIssueGroupRow, OpsIssueStateRow
from daimon.core.stores.thread_agent_bindings import create_binding
from daimon.core.stores.turn_outcomes import answer_stats
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn.outcomes import TurnObservation, drain_outcomes
from daimon.core.turn.state import ContentBlock, ToolUseBlock, TurnState
from daimon.core.turn.termination import TerminationReason
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_account, make_dm_conversation, make_tenant
from sqlalchemy import delete, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

NOW = datetime(2026, 11, 22, 12, 0, tzinfo=UTC)


def _event(tenant_id: uuid.UUID | None, **fields: object) -> OpsEvent:
    base: dict[str, object] = {"reason": "timeout", "agent_id": "agent-1", "platform": "web"}
    return OpsEvent("turn.failed", tenant_id, **{**base, **fields})  # pyright: ignore[reportArgumentType]


def _group(
    *, last_seen: datetime, severity: str = "error", state: str | None = None, people: int = 1
) -> OpsIssueGroupRow:
    record = record_of(_event(uuid.uuid4()), at=last_seen)
    latest = {**record.__dict__, "id": uuid.uuid4(), "severity": severity}
    held = (
        OpsIssueStateRow(fingerprint=record.fingerprint, state=state, by_account_id=None, at=NOW)  # pyright: ignore[reportArgumentType]
        if state
        else None
    )
    return OpsIssueGroupRow.model_validate(
        {
            "fingerprint": record.fingerprint,
            "events": 1,
            "people": people,
            "first_seen": last_seen,
            "last_seen": last_seen,
            "latest": latest,
            "state": held,
        }
    )


def test_a_reason_is_one_token_and_anything_else_is_other() -> None:
    assert clean_reason("timeout") == "timeout" and clean_reason("502") == "502"
    assert clean_reason("could not connect to db at 10.0.0.1") == "other", "no sentence is kept"
    assert clean_reason(None) is None
    assert clean_note("  one\n two  ") == "one two", "a note is one line"
    assert len(clean_note("x" * 500) or "") == 300, "and is cut to its limit"


def test_a_fingerprint_names_the_issue_and_a_person_only_where_the_code_says() -> None:
    a = fingerprint_of("turn.failed", "turn", "agent-1", "timeout", "p1")
    assert a == fingerprint_of("turn.failed", "turn", "agent-1", "timeout", "p2"), "not per person"
    assert a != fingerprint_of("turn.failed", "turn", "agent-1", "upstream", None), "per reason"
    reconnect = [
        fingerprint_of("connector.reconnect_needed", "bridge", "drive", "expired", person)
        for person in ("p1", "p2")
    ]
    assert reconnect[0] != reconnect[1], "a connector needing a sign-in is one issue per person"
    assert uuid.UUID(a), "a valid UUID string, so it pages like any keyset cursor"


def test_a_resolved_issue_returns_when_it_recurs_and_a_muted_one_does_not() -> None:
    quiet = _group(last_seen=NOW - timedelta(hours=1), state="resolved")
    assert state_of(quiet) == ("resolved", False), "resolved after its last event"
    again = _group(last_seen=NOW + timedelta(minutes=1), state="resolved")
    assert state_of(again) == ("open", True), "a newer event reopens it, marked regressed"
    muted = _group(last_seen=NOW + timedelta(minutes=1), state="muted")
    assert state_of(muted) == ("muted", False), "muted stays hidden whatever arrives"


def test_status_is_failing_degraded_or_healthy_from_the_last_hour() -> None:
    error = _group(last_seen=NOW)
    assert status_of(answers=100, failed=10, hour=[]) == "healthy"
    assert status_of(answers=100, failed=21, hour=[]) == "failing", "over 20% of 20+ answers"
    assert status_of(answers=10, failed=9, hour=[]) == "healthy", "too few answers to judge"
    assert status_of(answers=0, failed=0, hour=[error]) == "degraded", "an open error issue"
    assert (
        status_of(answers=0, failed=0, hour=[_group(last_seen=NOW, severity="warning")])
        == "healthy"
    )
    assert status_of(answers=0, failed=0, hour=[_group(last_seen=NOW, people=3)]) == "failing"
    muted = _group(last_seen=NOW, state="muted", people=5)
    assert status_of(answers=0, failed=0, hour=[muted]) == "healthy", "a muted issue is not counted"


def test_windows_parse_and_attention_lists_errors_first() -> None:
    assert parse_window("15m") == timedelta(minutes=15) and parse_window("7d") == timedelta(days=7)
    with pytest.raises(ValueError, match="window"):
        parse_window("soon")
    assert attention_of([]) == [], "nothing needs attention"


async def test_a_workspace_reads_only_its_own_events_and_states(db_session: AsyncSession) -> None:
    mine, theirs = await make_tenant(db_session), await make_tenant(db_session)
    record = record_of(_event(mine.id), at=NOW)
    await store.record_ops_events(db_session, tenant_id=mine.id, events=[record])
    await store.record_ops_events(db_session, tenant_id=theirs.id, events=[record])
    await store.set_issue_state(
        db_session,
        tenant_id=theirs.id,
        fingerprint=record.fingerprint,
        state="muted",
        by_account_id=None,
        at=NOW,
    )
    since = NOW - timedelta(days=1)

    groups = await store.list_issue_groups(db_session, tenant_id=mine.id, since=since)
    events = await store.list_issue_events(
        db_session, tenant_id=mine.id, fingerprint=record.fingerprint, before=None, limit=10
    )
    by_area = await store.count_by_area(db_session, tenant_id=mine.id, since=since)

    assert [g.events for g in groups] == [1], "only this workspace's event is counted"
    assert groups[0].state is None, "the other workspace's mute is not mine"
    assert len(events) == 1 and by_area == {"turn": 1}, "events and totals the same"
    assert await store.list_issue_groups(db_session, tenant_id=uuid.uuid4(), since=since) == []


async def test_repeats_within_the_window_make_one_row_and_a_bad_reason_is_other(
    db_session: AsyncSession, db_engine: AsyncEngine
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    for _ in range(4):
        report_ops_event(sm, _event(tenant.id))
    await asyncio.sleep(0.01)
    last_repeat = datetime.now(UTC)
    report_ops_event(sm, _event(tenant.id))
    report_ops_event(sm, _event(tenant.id, reason="boom: secret text here"))
    report_ops_event(sm, _event(None))
    await drain_ops_events()
    async with sm() as session:
        groups = await store.list_issue_groups(
            session, tenant_id=tenant.id, since=datetime.now(UTC) - timedelta(hours=1)
        )

    assert sorted(g.events for g in groups) == [1, 5], "five repeats share one row's count"
    repeated = next(g for g in groups if g.events == 5)
    assert repeated.last_seen >= last_repeat, "the row is stamped with its newest repeat"
    assert {g.latest.reason for g in groups} == {"timeout", "other"}, "free text is not stored"


async def test_a_failed_turn_leaves_an_event_in_its_area_and_a_shed_one_is_only_shed(
    db_session: AsyncSession, db_engine: AsyncEngine
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    TurnObservation(sm, tenant.id, "discord", is_dm=True).finish(reason=TerminationReason.UPSTREAM)
    TurnObservation(sm, tenant.id, "discord").finish(reason=TerminationReason.COMPLETED)
    TurnObservation(sm, tenant.id, "slack").finish(
        reason=TerminationReason.ADMISSION_CONCURRENCY_SHED
    )
    await drain_outcomes()
    await drain_ops_events()
    async with sm() as session:
        groups = await store.list_issue_groups(
            session, tenant_id=tenant.id, since=datetime.now(UTC) - timedelta(hours=1)
        )

    assert sorted((g.latest.code, g.latest.area, g.latest.reason) for g in groups) == [
        ("turn.failed", "dm", "upstream"),
        ("turn.shed", "turn", "admission_concurrency_shed"),
    ], "the failed turn in the direct message area; the shed turn is not also a failure"


async def test_failed_bridged_tool_calls_make_one_event_per_server_per_turn(
    db_session: AsyncSession, db_engine: AsyncEngine
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(db_engine, expire_on_commit=False)

    def call(server: str, *, failed: bool) -> ToolUseBlock:
        return ToolUseBlock(
            kind="tool_use",
            id=str(uuid.uuid4()),
            type="agent.mcp_tool_use",
            name="search",
            input={},
            mcp_server_name=server,
            status="failed" if failed else "complete",
            is_error=failed,
        )

    content: list[ContentBlock] = [
        call("crm", failed=True),
        call("crm", failed=True),
        call("docs", failed=False),
        call(DAIMON_SERVER_NAME, failed=True),
    ]
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    TurnObservation(sm, tenant.id, "discord", account_id=account.id).finish(
        state=TurnState(content=content)
    )
    await drain_outcomes()
    await drain_ops_events()
    async with sm() as session:
        groups = await store.list_issue_groups(
            session, tenant_id=tenant.id, since=datetime.now(UTC) - timedelta(hours=1)
        )

    assert [(g.latest.code, g.latest.subject_key, g.events, g.people) for g in groups] == [
        ("bridge.tool_errors", "crm", 1, 1)
    ], "one event for the failing server, with its person; daimon's own refusals add none"


async def test_answers_count_only_the_turns_logged_as_turn_finished(
    db_session: AsyncSession, db_engine: AsyncEngine
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    TurnObservation(sm, tenant.id, "discord").finish(reason=TerminationReason.UPSTREAM)
    TurnObservation(sm, tenant.id, "discord").finish(reason=TerminationReason.COMPLETED)
    # Not in the GCP denominator: an unprompted turn, a CLI run and a boundary's catch-all.
    TurnObservation(sm, tenant.id, "discord", alertable=False).finish(
        reason=TerminationReason.UPSTREAM
    )
    TurnObservation(sm, tenant.id, "cli").finish(reason=TerminationReason.UPSTREAM)
    TurnObservation(sm, tenant.id, "slack").finish(reason=TerminationReason.CEILING, fallback=True)
    await drain_outcomes()
    await drain_ops_events()
    async with sm() as session:
        stats = await answer_stats(
            session,
            tenant_id=tenant.id,
            since=datetime.now(UTC) - timedelta(hours=1),
            until=datetime.now(UTC) + timedelta(minutes=1),
        )

    assert (stats.answers, stats.failed) == (2, 1), "only turns logged as turn.finished count"


async def test_an_event_that_cannot_be_written_is_swallowed(
    db_session: AsyncSession, db_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()

    async def broken(*_a: object, **_k: object) -> None:
        raise RuntimeError("PRIVATE VALUE")

    monkeypatch.setattr(ops_events, "record_ops_events", broken)
    report_ops_event(async_sessionmaker(db_engine), _event(tenant.id, reason="upstream"))
    await asyncio.wait_for(drain_ops_events(), timeout=5)


@pytest.mark.parametrize(
    ("failure", "expected_calls", "expected_rows", "expected_log"),
    [
        ("flush-once", ["flush", "rollback", "flush", "commit"], 1, None),
        ("flush-twice", ["flush", "rollback", "flush", "rollback"], 0, "ops.event_unrecorded"),
        ("rollback", ["flush", "rollback"], 0, "ops.event_unrecorded"),
        ("commit", ["flush", "commit"], 1, "ops.event_commit_uncertain"),
        ("commit-runtime", ["flush", "commit"], 1, "ops.event_commit_uncertain"),
    ],
)
async def test_ops_event_retries_only_after_a_proven_rollback(
    db_session: AsyncSession,
    db_engine: AsyncEngine,
    failure: str,
    expected_calls: list[str],
    expected_rows: int,
    expected_log: str | None,
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    calls: list[str] = []

    def lost_reply() -> DBAPIError:
        return DBAPIError(None, None, OSError("PRIVATE ERROR DETAIL"))

    class FaultySession(AsyncSession):
        async def flush(self, objects=None) -> None:
            calls.append("flush")
            await super().flush(objects)
            if failure == "flush-twice" or (
                failure in {"flush-once", "rollback"} and calls.count("flush") == 1
            ):
                raise lost_reply()

        async def rollback(self) -> None:
            calls.append("rollback")
            await super().rollback()
            if failure == "rollback":
                raise lost_reply()

        async def commit(self) -> None:
            calls.append("commit")
            await super().commit()
            if failure == "commit":
                raise lost_reply()
            if failure == "commit-runtime":
                raise RuntimeError("PRIVATE ERROR DETAIL")

    sessions = async_sessionmaker(db_engine, class_=FaultySession, autobegin=False)
    with capture_logs() as logs:
        report_ops_event(sessions, _event(tenant.id), logged=False)
        await drain_ops_events()

    assert calls == expected_calls
    assert [entry["event"] for entry in logs if entry["event"].startswith("ops.")] == (
        [expected_log] if expected_log else []
    )
    assert "PRIVATE ERROR DETAIL" not in repr(logs)
    fingerprint = record_of(_event(tenant.id), at=NOW).fingerprint
    rows = await store.list_issue_events(
        db_session, tenant_id=tenant.id, fingerprint=fingerprint, before=None, limit=10
    )
    assert len(rows) == expected_rows


@pytest.mark.parametrize(
    ("external_cancel", "error_class"),
    [(True, "CancelledError"), (False, "TimeoutError")],
    ids=["cancel", "write-timeout"],
)
async def test_commit_interruption_is_logged_once(
    monkeypatch: pytest.MonkeyPatch, external_cancel: bool, error_class: str
) -> None:
    writer: asyncio.Task[object] | None = None
    commits = 0

    class InterruptedSession(AsyncSession):
        async def commit(self) -> None:
            nonlocal commits, writer
            commits += 1
            writer = asyncio.current_task()
            assert writer is not None
            loop = asyncio.get_running_loop()
            checkpoint = asyncio.Event()
            if external_cancel:
                loop.call_soon(writer.cancel)
            loop.call_soon(checkpoint.set)
            await checkpoint.wait()

    append = AsyncMock()
    monkeypatch.setattr(ops_events, "record_ops_events", append)
    if not external_cancel:
        # With no database I/O the first loop yield is inside commit.
        monkeypatch.setattr(ops_events, "_WRITE_TIMEOUT_S", 0.0)
    sessions = async_sessionmaker(class_=InterruptedSession, autobegin=False)
    with capture_logs() as logs:
        report_ops_event(sessions, _event(uuid.uuid4()), logged=False)
        await drain_ops_events()

    append.assert_awaited_once()
    assert commits == 1
    assert writer is not None and writer.cancelled() is external_cancel
    assert [
        (entry["event"], entry["error_class"])
        for entry in logs
        if entry["event"].startswith("ops.")
    ] == [("ops.event_commit_uncertain", error_class)]


async def test_counted_events_never_raise_and_name_what_was_lost() -> None:
    tenant_id = uuid.uuid4()
    unknown = OpsEvent("no.such.code", tenant_id)  # pyright: ignore[reportArgumentType]
    with capture_logs() as logs:
        await record_ops_counts(async_sessionmaker(), [(unknown, 2)])
        await record_ops_counts(async_sessionmaker(), [(_event(tenant_id), 2)])
    assert [(entry["event"], entry["code"], entry["error_class"]) for entry in logs] == [
        ("ops.event_unrecorded", "no.such.code", "KeyError"),
        ("ops.event_unrecorded", "turn.failed", "UnboundExecutionError"),
    ]


async def test_a_removed_workspace_loses_only_its_own_counted_event(
    db_session: AsyncSession, db_engine: AsyncEngine
) -> None:
    removed = await make_tenant(db_session)
    kept = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    erased = uuid.uuid4()
    async with sm() as session, session.begin():
        await session.execute(delete(Tenant).where(Tenant.id == removed.id))
        session.add(ErasedAccount(account_id=erased))

    # A caller mid-transaction on its own checked-out connection, as product callers are.
    held = await db_session.connection()
    with capture_logs() as bound_logs:
        await record_ops_counts(
            async_sessionmaker(bind=held, expire_on_commit=False),
            [(_event(kept.id, reason="ceiling"), 7)],
        )
    await db_session.rollback()
    assert bound_logs == []

    with capture_logs() as logs:
        await record_ops_counts(
            sm,
            [
                (_event(kept.id), 3),
                (OpsEvent("no.such.code", kept.id), 5),  # pyright: ignore[reportArgumentType]
                (_event(removed.id), 2),
                (_event(kept.id, reason="upstream"), 2147483648),
                # PostgreSQL refuses this text (SQLSTATE 22021): the row's own data.
                (_event(kept.id, reason="upstream", session_id="a\x00b"), 6),
                (_event(kept.id, reason="auth"), 4),
                # The erased-account guard refuses this one (a trigger's P0001).
                (_event(kept.id, reason="upstream", account_id=erased), 8),
                (_event(kept.id, reason="rate_limit"), 9),
            ],
        )

    async with sm() as session:
        written = (
            await session.execute(
                select(OpsEventModel.tenant_id, OpsEventModel.reason, OpsEventModel.count)
                .where(OpsEventModel.tenant_id.in_([removed.id, kept.id]))
                .order_by(OpsEventModel.count)
            )
        ).all()
    assert [tuple(row) for row in written] == [
        (kept.id, "timeout", 3),
        (kept.id, "auth", 4),
        (kept.id, "ceiling", 7),
        (kept.id, "rate_limit", 9),
    ]
    assert [(entry["event"], entry["code"], entry["error_class"]) for entry in logs] == [
        ("ops.event_unrecorded", "no.such.code", "KeyError"),
        ("ops.event_unrecorded", "turn.failed", "IntegrityError"),
        ("ops.event_unrecorded", "turn.failed", "DBAPIError"),
        ("ops.event_unrecorded", "turn.failed", "DBAPIError"),
        ("ops.event_unrecorded", "turn.failed", "DBAPIError"),
    ]


async def test_counted_writes_only_start_inside_their_window(
    db_session: AsyncSession, db_engine: AsyncEngine
) -> None:
    kept = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    # The window opens at 0.0 and is 10.0 long: in time for the first, late for the second.
    readings = iter((0.0, 0.0, 10.0))

    with capture_logs() as logs:
        await record_ops_counts(
            sm,
            [
                # Neither has a row to write, so neither is tried nor counted as left.
                (_event(None, reason="config"), 6),
                (_event(kept.id, reason="conflict"), 0),
                (_event(kept.id), 3),
                (_event(kept.id, reason="auth"), 4),
                (_event(None, reason="config"), 7),
                (_event(kept.id, reason="upstream"), 5),
            ],
            start_within_s=10.0,
            now=lambda: next(readings),
        )

    async with sm() as session:
        written = (
            await session.execute(
                select(OpsEventModel.reason, OpsEventModel.count).where(
                    OpsEventModel.tenant_id == kept.id
                )
            )
        ).all()
    assert [tuple(row) for row in written] == [("timeout", 3)]
    assert [
        (entry["event"], entry["code"], entry["error_class"], entry["events"]) for entry in logs
    ] == [("ops.event_unrecorded", "turn.failed", "TimeoutError", 2)]
    assert list(readings) == []


async def test_a_cancelled_caller_starts_no_more_counted_writes(
    db_session: AsyncSession, db_engine: AsyncEngine
) -> None:
    kept = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(db_engine, expire_on_commit=False)

    # The first write waits for this lock, so the caller is cancelled mid-write.
    await db_session.execute(text("LOCK TABLE ops_events IN ACCESS EXCLUSIVE MODE"))

    async def waiting() -> bool:
        return bool(
            await db_session.scalar(
                text(
                    "SELECT count(*) FROM pg_locks "
                    "WHERE NOT granted AND relation = 'ops_events'::regclass "
                    "AND pg_backend_pid() = ANY(pg_blocking_pids(pid))"
                )
            )
        )

    with capture_logs() as logs:
        caller = asyncio.create_task(
            record_ops_counts(
                sm,
                [
                    (_event(kept.id), 3),
                    (_event(kept.id, reason="auth"), 4),
                    (_event(kept.id, reason="upstream"), 5),
                ],
            )
        )
        assert await eventually(waiting)
        caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller
    await db_session.rollback()

    # The write that was under way is not called unrecorded: nobody knows. Two never started.
    assert [
        (entry["event"], entry["code"], entry["error_class"], entry.get("events")) for entry in logs
    ] == [
        ("ops.event_write_interrupted", "turn.failed", "CancelledError", None),
        ("ops.event_unrecorded", "turn.failed", "CancelledError", 2),
    ]
    async with sm() as session:
        assert (
            await session.execute(
                select(OpsEventModel.count).where(OpsEventModel.tenant_id == kept.id)
            )
        ).all() == []


async def test_a_write_cancelled_at_its_commit_is_uncertain_and_the_rest_are_not_started(
    db_session: AsyncSession, db_engine: AsyncEngine
) -> None:
    kept = await make_tenant(db_session)
    await db_session.commit()
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    key = uuid.uuid4().int % 2**62
    # A check that runs at COMMIT and waits for a lock this test holds: the insert succeeds
    # and the commit is the statement that is under way when the caller is cancelled.
    await db_session.execute(
        text(
            f"CREATE FUNCTION hold_commit() RETURNS trigger LANGUAGE plpgsql AS "
            f"$$ BEGIN PERFORM pg_advisory_xact_lock({key}); RETURN NULL; END $$"
        )
    )
    await db_session.execute(
        text(
            "CREATE CONSTRAINT TRIGGER hold_commit AFTER INSERT ON ops_events "
            "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold_commit()"
        )
    )
    await db_session.commit()
    try:
        await db_session.execute(text(f"SELECT pg_advisory_xact_lock({key})"))

        async def waiting() -> bool:
            return bool(
                await db_session.scalar(
                    text(
                        "SELECT count(*) FROM pg_locks WHERE NOT granted "
                        "AND locktype = 'advisory' "
                        "AND pg_backend_pid() = ANY(pg_blocking_pids(pid))"
                    )
                )
            )

        with capture_logs() as logs:
            caller = asyncio.create_task(
                record_ops_counts(
                    sm,
                    [
                        (_event(kept.id), 3),
                        (_event(kept.id, reason="auth"), 4),
                        (_event(kept.id, reason="upstream"), 5),
                    ],
                )
            )
            assert await eventually(waiting)
            caller.cancel()
            with pytest.raises(asyncio.CancelledError):
                await caller
        await db_session.rollback()
    finally:
        await db_session.rollback()
        await db_session.execute(text("DROP TRIGGER hold_commit ON ops_events"))
        await db_session.execute(text("DROP FUNCTION hold_commit()"))
        await db_session.commit()

    assert [
        (entry["event"], entry["code"], entry["error_class"], entry.get("events")) for entry in logs
    ] == [
        ("ops.event_commit_uncertain", "turn.failed", "CancelledError", None),
        ("ops.event_write_interrupted", "turn.failed", "CancelledError", None),
        ("ops.event_unrecorded", "turn.failed", "CancelledError", 2),
    ]


async def test_a_database_that_refuses_everything_loses_each_event_and_says_so(
    db_session: AsyncSession, db_engine: AsyncEngine
) -> None:
    kept = await make_tenant(db_session)
    await db_session.commit()
    elsewhere = db_engine.execution_options(schema_translate_map={None: "no_such_schema"})

    with capture_logs() as logs:
        await record_ops_counts(
            async_sessionmaker(elsewhere, expire_on_commit=False),
            [(_event(kept.id), 3), (_event(kept.id, reason="auth"), 4)],
        )

    assert [(entry["event"], entry["code"], entry["error_class"]) for entry in logs] == [
        ("ops.event_unrecorded", "turn.failed", "ProgrammingError"),
        ("ops.event_unrecorded", "turn.failed", "ProgrammingError"),
    ]
    async with async_sessionmaker(db_engine)() as session:
        assert (
            await session.execute(
                select(OpsEventModel.count).where(OpsEventModel.tenant_id == kept.id)
            )
        ).all() == []


async def test_full_queue_coalesces_repeats_and_shutdown_drains(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ops_events, "_MAX_PENDING", 1)
    entered, finish = asyncio.Event(), asyncio.Event()
    written: list[tuple[str | None, int]] = []

    async def write(_sessions, _tenant_id, window) -> None:
        entered.set()
        await finish.wait()
        written.append((window.event.reason, window.count))

    monkeypatch.setattr(ops_events, "_write", write)
    sessions = async_sessionmaker()
    tenant_id = uuid.uuid4()
    with capture_logs() as logs:
        report_ops_event(sessions, _event(tenant_id), logged=False)
        report_ops_event(sessions, _event(tenant_id), logged=False)
        report_ops_event(sessions, _event(tenant_id, reason="upstream"), logged=False)
        assert [entry["event"] for entry in logs] == ["ops.event_queue_full"]

    drain = asyncio.create_task(drain_ops_events())
    try:
        await entered.wait()
        assert not drain.done()
        assert written == []
    finally:
        finish.set()
        await drain

    assert written == [("timeout", 2)]
    assert not ops_events._OPEN
    assert not ops_events._PENDING


async def test_retention_removes_old_events_and_only_orphaned_states(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    old, fresh = (
        record_of(_event(tenant.id, reason=reason), at=at)
        for reason, at in (("upstream", NOW - timedelta(days=40)), ("timeout", NOW))
    )
    await store.record_ops_events(db_session, tenant_id=tenant.id, events=[old, fresh])
    for record in (old, fresh):
        await store.set_issue_state(
            db_session,
            tenant_id=tenant.id,
            fingerprint=record.fingerprint,
            state="muted",
            by_account_id=None,
            at=NOW - timedelta(days=39),
        )
    await db_session.commit()

    removed = await sweep_ops_events(db_session_factory, now=NOW, retention_days=30, batch=1)
    groups = await store.list_issue_groups(
        db_session, tenant_id=tenant.id, since=NOW - timedelta(days=60)
    )

    assert removed == 1, "the 40-day-old event goes"
    assert [(g.fingerprint, g.state is not None) for g in groups] == [(fresh.fingerprint, True)], (
        "a mute on an issue still seen stays; the one on a vanished issue goes"
    )


async def test_a_persons_events_go_with_their_account(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    gone, kept = (
        await make_account(db_session, tenant=tenant),
        await make_account(db_session, tenant=tenant),
    )
    records = [
        record_of(_event(tenant.id, account_id=account.id), at=NOW) for account in (gone, kept)
    ]
    await store.record_ops_events(db_session, tenant_id=tenant.id, events=records)

    assert await store.count_for_account(db_session, account_id=gone.id) == 1
    assert await store.delete_for_account(db_session, account_id=gone.id) == 1
    assert await store.count_for_account(db_session, account_id=kept.id) == 1, "only theirs"


async def test_an_unanswered_dm_names_its_person_and_bound_agent(
    db_session: AsyncSession, db_engine: AsyncEngine
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    conversation = await make_dm_conversation(db_session, tenant=tenant, account_id=account.id)
    await create_binding(
        db_session,
        tenant_id=tenant.id,
        platform=tenant.platform,
        parent_channel_id=conversation.channel_id,
        thread_id=conversation.scope_id,
        responder_ma_agent_id="agent_dm",
        responder_name="helper",
        kind="owner",
    )
    await db_session.commit()
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    await report_dm_issue(
        sm,
        tenant.id,
        "reply",
        platform=tenant.platform,
        route_key=conversation.route_key,
        user_id=conversation.external_user_id,
    )
    await report_dm_issue(sm, tenant.id, "queue_full", platform=tenant.platform, user_id="nobody")
    await drain_ops_events()
    async with sm() as session:
        groups = await store.list_issue_groups(
            session, tenant_id=tenant.id, since=datetime.now(UTC) - timedelta(hours=1)
        )

    assert sorted(
        (g.latest.code, g.latest.reason, g.latest.agent_id, g.latest.account_id) for g in groups
    ) == [
        ("dm.failed", "reply", "agent_dm", account.id),
        ("turn.shed", "queue_full", None, None),
    ], "the conversation's person and agent; an unknown person is left out"
