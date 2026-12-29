"""run_routine hands the caller to the core call the web uses; report_routine_problem records
only for the routine signed into a live fire's credential."""

import ast
import asyncio
import uuid
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import routine_run as tool
from daimon.core import scheduler
from daimon.core.fire import failure
from daimon.core.lead_intake_execution import current_intake_execution
from daimon.core.ops_events import drain_ops_events
from daimon.core.routine_service import RoutineRefused
from daimon.core.stores import lead_intake
from daimon.core.stores.lead_intake import execution_is_active, fire_revision, routine_execution
from daimon.core.stores.ops_events import list_issue_groups
from daimon.core.stores.routines import get_routine
from daimon.core.turn.outcomes import current_outcome, drain_outcomes
from daimon.testing.coordination import wait_parked
from daimon.testing.factories import make_routine, make_tenant
from fastmcp.exceptions import ToolError
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from .parity_fakes import fake_runtime, make_auth


async def test_run_when_called_then_returns_queue_data_only(monkeypatch):
    rid = uuid.uuid4()

    async def fake_run_now(_env, _caller, routine_id):
        return SimpleNamespace(id=routine_id, next_fire_at=None)

    monkeypatch.setattr(tool.routine_service, "run_now", fake_run_now)
    monkeypatch.setattr(tool, "_env", lambda *_: object())
    monkeypatch.setattr(tool, "_caller", lambda *_: object())
    out = await tool._run_routine_impl(fake_runtime(), make_auth(admin=False), rid)
    assert out.routine_id == str(rid), "the result names the routine that was queued"


async def test_run_when_core_refuses_then_tool_error(monkeypatch):
    async def refuse(*_args):
        raise RoutineRefused("paused")

    monkeypatch.setattr(tool.routine_service, "run_now", refuse)
    monkeypatch.setattr(tool, "_env", lambda *_: object())
    monkeypatch.setattr(tool, "_caller", lambda *_: object())
    with pytest.raises(ToolError):
        await tool._run_routine_impl(fake_runtime(), make_auth(), uuid.uuid4())


async def test_report_problem_when_not_a_routine_run_then_refused():
    """A chat or outside caller has no signed routine, so nothing is recorded."""
    with pytest.raises(ToolError, match="Only a running routine"):
        await tool._report_routine_problem_impl(fake_runtime(), make_auth(), "other", "stuck")


@pytest.mark.parametrize(
    ("channel_id", "note"),
    [("C1", "The report folder is not shared."), (None, None)],
    ids=["channel_output", "private_output_drops_the_note"],
)
async def test_report_problem_in_a_live_fire_then_recorded_against_the_signed_routine(
    db_session, committing_sessionmaker, channel_id, note
):
    """The event names the routine from the credential, and only while its fire runs. A
    routine with private output keeps its note from the admins; its category still counts."""
    tenant = await make_tenant(db_session)
    routine = await make_routine(
        db_session, tenant=tenant, created_by_user_id="7", channel_id=channel_id
    )
    await db_session.commit()
    runtime = cast(McpRuntime, SimpleNamespace(session_factory=committing_sessionmaker))
    async with routine_execution(
        committing_sessionmaker, tenant.id, routine.id, lifetime_s=60, started_private=False
    ):
        grant = current_intake_execution.get()
        assert grant is not None, "every fire holds a grant"
        auth = replace(make_auth(), tenant_id=tenant.id, routine_id=grant[0], execution_id=grant[1])
        out = await tool._report_routine_problem_impl(
            runtime, auth, "blocked_access", "The report folder  is not shared."
        )
    await drain_ops_events()
    async with committing_sessionmaker() as session:
        groups = await list_issue_groups(
            session, tenant_id=tenant.id, since=datetime.now(UTC) - timedelta(hours=1)
        )
    assert out.routine_id == str(routine.id), "the tool names the signed routine"
    assert [
        (g.latest.code, g.latest.routine_id, g.latest.reason, g.latest.note) for g in groups
    ] == [("routine.goal_unmet", routine.id, "blocked_access", note)], (
        "one event for the routine, its category and the agent's one-line note"
    )
    with pytest.raises(ToolError):
        await tool._report_routine_problem_impl(runtime, auth, "other", "late")


@pytest.mark.parametrize("case", ["retired", "both-writes-unconfirmed", "grant-unavailable"])
async def test_late_problem_report_after_scheduler_cancellation(
    db_session, pooled_sessionmaker, db_committing_engine, monkeypatch, case
):
    """Use a scheduler-issued identity and read committed state on fresh connections."""
    # The intercepted timer records the shipped one-second cleanup budget.
    monkeypatch.setattr(failure, "FIRE_ERROR_WRITE_TIMEOUT_S", 1.0)
    now = datetime(2026, 10, 26, 12, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    routine = await make_routine(
        db_session,
        tenant=tenant,
        created_by_user_id="user-1",
        channel_id="C1",
        cron_expr="* * * * *",
        next_fire_at=now - timedelta(minutes=1),
    )
    await db_session.commit()
    sm = pooled_sessionmaker
    runtime = cast(McpRuntime, SimpleNamespace(session_factory=sm))
    dispatcher = scheduler.RoutineDispatcher(1, clock=lambda: now)
    bound = asyncio.Event()
    auths = []
    signals = []
    offers = []
    original_guard = scheduler.fire_guarded
    original_tell = scheduler.tell_owner
    original_begin = AsyncSession.begin
    original_execute = AsyncSession.execute
    timers, writers, journal = {}, {}, []
    reached = {name: asyncio.Event() for name in ("first", "settlement")}
    stage = None
    task = None
    locked = case != "retired"

    async def fire(row):
        grant = current_intake_execution.get()
        assert grant is not None
        auths.append(
            replace(make_auth(), tenant_id=tenant.id, routine_id=grant[0], execution_id=grant[1])
        )
        outcome = current_outcome.get()
        assert outcome is not None
        outcome.session_id = "session-example"
        bound.set()
        await asyncio.Event().wait()

    async def observe_guard(*args, **kwargs):
        try:
            return await original_guard(*args, **kwargs)
        except asyncio.CancelledError as error:
            signals.append(error.args)
            raise

    def tell(notifier, row, reason, *, channel_told):
        offers.append((reason, channel_told))
        original_tell(notifier, row, reason, channel_told=channel_told)

    def set_deadline(module, name):
        @asynccontextmanager
        async def deadline(delay):
            nonlocal stage
            marker = "cleanup" if name == "settlement" and name in timers else name
            assert marker not in timers
            stage = marker
            try:
                async with asyncio.timeout(None) as timer:
                    timers[marker] = (delay, timer, asyncio.current_task())
                    yield timer
            finally:
                stage = None

        def deadline_at(end):
            return deadline(1)

        overrides = {"timeout": deadline, "timeout_at": deadline_at}
        monkeypatch.setattr(module, "asyncio", SimpleNamespace(**(vars(asyncio) | overrides)))

    def begin(session):
        if stage is not None and asyncio.current_task() is timers[stage][2]:
            marker = stage
            for source, value in (("after_commit", "commit"), ("after_rollback", "rollback")):

                def record(_, marker=marker, value=value):
                    journal.append((marker, value))

                event.listen(session.sync_session, source, record, once=True)
        return original_begin(session)

    async def execute(session, statement, *args, **kwargs):
        result = await original_execute(session, statement, *args, **kwargs)
        table = getattr(getattr(statement, "table", None), "name", None)
        if (
            stage == "cleanup"
            and asyncio.current_task() is timers[stage][2]
            and case == "grant-unavailable"
            and table == "lead_intake_executions"
            and getattr(statement, "is_delete", False)
        ):
            assert result.rowcount == 1
            timers["cleanup"][1].reschedule(asyncio.get_running_loop().time() - 1)
            await asyncio.Event().wait()
            raise AssertionError("grant cleanup did not expire")
        return result

    def starting_update(connection, cursor, statement, params, context, many):
        if stage not in reached or asyncio.current_task() is not timers[stage][2]:
            return
        sql = " ".join(statement.lower().split())
        if sql.startswith("update routines set") and "last_error" in sql:
            writers[stage] = connection.connection.driver_connection.get_server_pid()
            reached[stage].set()

    async def verify_blocked_and_expire(name, holder):
        await wait_parked(reached[name], task, name)
        query = text("SELECT :holder = ANY(pg_blocking_pids(:writer))")
        async with sm() as observer:
            while not task.done():
                if await observer.scalar(query, {"holder": holder, "writer": writers[name]}):
                    break
            else:
                raise AssertionError(f"{name} stopped before the routine row blocked its UPDATE")
        delay, timer, _ = timers[name]
        assert delay == 1
        timer.reschedule(asyncio.get_running_loop().time() - 1)

    monkeypatch.setattr(scheduler, "fire_guarded", observe_guard)
    monkeypatch.setattr(scheduler, "tell_owner", tell)
    monkeypatch.setattr(AsyncSession, "begin", begin)
    monkeypatch.setattr(AsyncSession, "execute", execute)
    set_deadline(failure, "first")
    set_deadline(scheduler, "settlement")
    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", starting_update)
    try:
        with capture_logs() as logs:
            await scheduler.run_one_tick(
                now=now,
                sm=sm,
                fire=fire,
                max_age=timedelta(minutes=15),
                max_concurrent_fires=1,
                dispatch_timeout_s=60,
                dispatcher=dispatcher,
            )
            task = dispatcher._tasks[routine.id]
            await wait_parked(bound, task, "bound scheduler fire")
            [auth] = auths
            identity = auth.execution_id
            assert identity is not None
            async with sm() as before:
                assert await execution_is_active(before, tenant.id, routine.id, identity)
                revision = await fire_revision(before, tenant.id, routine.id, identity)
                assert revision is not None
                expiry = await before.scalar(
                    text(
                        "SELECT expires_at FROM lead_intake_executions "
                        "WHERE tenant_id=:tenant AND id=:id"
                    ),
                    {"tenant": tenant.id, "id": identity},
                )
                assert expiry is not None
            if locked:
                async with sm() as blocker, blocker.begin():
                    holder = await blocker.scalar(text("SELECT pg_backend_pid()"))
                    await blocker.execute(
                        text("SELECT id FROM routines WHERE id=:id FOR UPDATE"), {"id": routine.id}
                    )
                    async with sm() as grant_session, grant_session.begin():
                        lock_grant = text(
                            "SELECT id FROM lead_intake_executions WHERE id=:id FOR UPDATE NOWAIT"
                        )
                        assert await grant_session.scalar(lock_grant, {"id": identity}) == identity
                    task.cancel("scheduler shutdown")
                    await verify_blocked_and_expire("first", holder)
                    await verify_blocked_and_expire("settlement", holder)
                    with pytest.raises(asyncio.CancelledError, match="scheduler shutdown"):
                        await task
                    async with sm() as independent:
                        active = await execution_is_active(
                            independent, tenant.id, routine.id, identity
                        )
                    assert active is (case == "grant-unavailable")
            else:
                task.cancel("scheduler shutdown")
                with pytest.raises(asyncio.CancelledError, match="scheduler shutdown"):
                    await task

        async with sm() as fresh:
            row = await get_routine(fresh, routine.id, tenant_id=tenant.id)
            assert row is not None
            active = await execution_is_active(fresh, tenant.id, routine.id, identity)
            revision_after = await fire_revision(fresh, tenant.id, routine.id, identity)
        diagnostic = [
            entry["error_class"]
            for entry in logs
            if entry["event"] == "scheduler.interrupted_completion_unconfirmed"
        ]
        cleanup_errors = [
            entry
            for entry in logs
            if entry["event"] == "scheduler.execution_grant_retirement_unconfirmed"
        ]
        assert task.cancelled()
        assert task.cancelling() == 1
        assert signals == [("scheduler shutdown",)]
        if locked:
            assert row.last_finished_at is row.last_finished_claim_at is row.last_error is None
            assert row.last_result_tail is None
            assert row.next_fire_at == now + timedelta(minutes=1)
            assert diagnostic == ["TimeoutError"]
            assert offers == []
            assert timers["first"][1].expired()
            assert timers["settlement"][1].expired()
            assert list(timers) == ["first", "settlement", "cleanup"]
            assert timers["cleanup"][0] == 1
            assert journal == [
                ("first", "rollback"),
                ("settlement", "rollback"),
                ("cleanup", "rollback" if case == "grant-unavailable" else "commit"),
            ]
        else:
            assert row.last_finished_at is not None
            assert row.last_finished_claim_at == now
            assert row.last_error == "scheduler_shutdown"
            assert diagnostic == []
            assert journal == [("first", "commit"), ("settlement", "commit")]
            assert list(timers) == ["first", "settlement"]

        if case == "grant-unavailable":
            assert active is True
            assert revision_after == revision
            assert timers["cleanup"][1].expired()
            assert len(cleanup_errors) == 1
            warning = cleanup_errors[0]
            assert warning["error_class"] == "TimeoutError"
            assert warning["tenant_id"] == str(tenant.id)
            assert warning["routine_id"] == str(routine.id)
            assert "error" not in warning and "exc_info" not in warning
            response = await tool._report_routine_problem_impl(runtime, auth, "other", "late")
            assert response.routine_id == str(routine.id)

            class Expired(datetime):
                @classmethod
                def now(cls, tz=None):
                    return expiry

            monkeypatch.setattr(lead_intake, "datetime", Expired)
            async with sm() as expired:
                assert not await execution_is_active(expired, tenant.id, routine.id, identity)
                assert await fire_revision(expired, tenant.id, routine.id, identity) is None
        else:
            assert active is False
            assert revision_after is None
            assert cleanup_errors == []
        with pytest.raises(ToolError, match="Only a running routine"):
            await tool._report_routine_problem_impl(runtime, auth, "other", "late")
    finally:
        event.remove(engine, "before_cursor_execute", starting_update)
        await dispatcher.close()
        await drain_outcomes()
        await drain_ops_events()


_REPO = Path(__file__).resolve().parents[5]
_OWNER_TEST = "packages/core/tests/test_routine_owner_notice.py"
#: What `report_routine_problem` tells the agent happens, each with the test that shows it.
REPORT_CLAIMS: dict[str, str] = {
    "Only inside a routine run": "packages/adapters/mcp/tests/tools/test_routine_run.py"
    "::test_report_problem_when_not_a_routine_run_then_refused",
    "admins see it on their issues page": "packages/adapters/mcp/tests/tools/test_routine_run.py"
    "::test_report_problem_in_a_live_fire_then_recorded_against_the_signed_routine",
    "Daimon tries to tell the routine's owner privately": "packages/core/tests/test_owner_notices.py"
    "::test_where_dms_are_closed_the_owner_is_not_told_and_the_reason_is_logged",
    "from `category` alone": f"{_OWNER_TEST}::test_a_reported_problem_is_told_from_its_category_alone",
    "once until a run reports none": f"{_OWNER_TEST}"
    "::test_a_finished_run_keeps_what_it_reported_and_its_owner_hears_once",
    "Nothing is posted for it": "packages/adapters/scheduler/tests/test_moved_routine_parity.py"
    "::test_a_run_that_reported_a_problem_still_posts_what_it_would",
}


def test_what_the_report_tool_says_happens_has_a_test() -> None:
    source = Path(cast(str, tool.__file__)).read_text()
    [doc] = [
        ast.get_docstring(node) or ""
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "report_routine_problem"
    ]
    said = " ".join(doc.split())
    for claim, node_id in REPORT_CLAIMS.items():
        assert claim in said, f"stale claim: {claim!r}"
        path, name = node_id.split("::")
        assert f"def {name}(" in (_REPO / path).read_text(), f"{node_id} backs {claim!r}"
