"""A routine's owner is told of a failure, or of a run that reported it could not do its task,
once per streak of each, from fixed facts only."""

import asyncio
import uuid
from datetime import UTC, datetime

import pytest
from daimon.core.fire.store import FireResult
from daimon.core.lead_intake_execution import current_intake_execution
from daimon.core.routine_delivery import record_failure, reported_problem
from daimon.core.routine_owner_notice import (
    ROUTINE_PROBLEMS,
    RoutineProblem,
    owner_notice_card,
    owner_notice_facts,
    owner_notice_prompt,
    problem_reason,
)
from daimon.core.scheduler import RoutineFireStore, drain_owner_notices, tell_owner
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import INTERRUPTED_ERROR, get_routine, update_routine
from daimon.core.turn.state import ToolUseBlock, TurnState
from daimon.core.turn.termination import TerminationReason
from daimon.testing.builders import new_routine
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2026, 11, 22, 12, 0, tzinfo=UTC)
RAW = "RuntimeError: quota for sk-secret exceeded on file q3-salaries.xlsx"


def _row(**fields: object) -> RoutineRow:
    base: dict[str, object] = {
        "id": uuid.uuid4(),
        "tenant_id": uuid.uuid4(),
        "created_by_user_id": "123",
        "agent_id": "ag_1",
        "agent_name": "analyst",
        "name": "Weekly readout",
        "cron_expr": "0 9 * * 1",
        "timezone": "UTC",
        "trigger_message": "summarise",
        "enabled": True,
        "next_fire_at": None,
        "last_fired_at": None,
        "last_error": None,
        "last_result_tail": None,
        "created_at": NOW,
        "updated_at": NOW,
    }
    return RoutineRow.model_validate({**base, **fields})


def test_the_notice_says_fixed_facts_and_never_the_raw_error() -> None:
    facts = owner_notice_facts(
        _row(last_error=RAW),
        TerminationReason.CEILING,
        platform="discord",
        agent_name="Analyst",
        channel_told=True,
        now=NOW,
        link="https://app.example.com/routines/1",
    )
    title, body = owner_notice_card(facts)
    for text in (owner_notice_prompt(facts), title, body):
        assert "sk-secret" not in text and "salaries" not in text, "no raw error text"
    assert "Weekly readout" in title, "the card names the routine"
    assert "ran too long" in body and "/routines" in body, "why it failed and how to pause"
    assert facts.next_run == f"<t:{int(datetime(2026, 11, 23, 9, tzinfo=UTC).timestamp())}:f>", (
        "the next run, shown in the reader's time"
    )


async def test_the_owner_is_told_only_when_a_failing_streak_starts() -> None:
    told: list[tuple[str | None, bool]] = []

    async def notify(row: RoutineRow, reason: str, channel_told: bool) -> None:
        told.append((row.last_error, channel_told))

    tell_owner(notify, _row(), TerminationReason.UPSTREAM, channel_told=True)
    tell_owner(notify, _row(last_error="earlier"), TerminationReason.UPSTREAM, channel_told=False)
    tell_owner(notify, _row(), None, channel_told=False)
    await drain_owner_notices(timeout_s=5)
    assert told == [(None, True)], (
        "the first failure only; a fire that did not run on purpose tells nobody"
    )


async def test_a_run_an_update_cut_short_is_told_once_and_mutes_no_real_failure() -> None:
    """One message per kind: a cut starts no failing streak, so the real failure after it
    is told too; a second cut, or a cut inside a failing streak, is not."""
    told: list[str] = []

    async def notify(row: RoutineRow, reason: str, channel_told: bool) -> None:
        told.append(reason)

    cut, real = TerminationReason.INTERRUPTED, TerminationReason.UPSTREAM
    tell_owner(notify, _row(), cut, channel_told=False)
    tell_owner(notify, _row(last_error=INTERRUPTED_ERROR), cut, channel_told=False)
    tell_owner(notify, _row(last_error=INTERRUPTED_ERROR), real, channel_told=True)
    tell_owner(notify, _row(last_error="earlier"), cut, channel_told=False)
    await drain_owner_notices(timeout_s=5)
    assert told == [cut, real]


@pytest.mark.parametrize(
    ("link", "run_now"), [("https://app.example.com/routines/1", True), (None, False)]
)
def test_a_run_an_update_cut_short_says_so_and_how_to_run_it_now(
    link: str | None, run_now: bool
) -> None:
    facts = owner_notice_facts(
        _row(),
        TerminationReason.INTERRUPTED,
        platform="teams",
        agent_name="Analyst",
        channel_told=True,
        now=NOW,
        link=link,
    )
    title, body = owner_notice_card(facts)
    assert title == 'Your routine "Weekly readout" did not finish'
    happened, then, *rest = body.splitlines()
    assert happened == "An update to Daimon stopped it 2026-11-22 12:00 UTC before it finished."
    assert then == "It runs again 2026-11-23 09:00 UTC." + (
        " To run it now, open it in the web app." if run_now else ""
    ), "the card says when it runs next, and points to the web app only with a link"
    assert rest[0] == facts.pause and rest[1:] == ([link] if link else [])
    assert "channel" not in body and "interrupted" not in body, "no room, no reason code"


async def test_a_reported_problem_has_its_own_streak_and_neither_mutes_the_other() -> None:
    told: list[str] = []

    async def notify(row: RoutineRow, reason: str, channel_told: bool) -> None:
        told.append(reason)

    problem = problem_reason("blocked_access")
    tell_owner(notify, _row(last_error="earlier"), problem, channel_told=False)
    tell_owner(notify, _row(last_problem="missing_input"), "upstream", channel_told=False)
    tell_owner(notify, _row(last_problem="missing_input"), problem, channel_told=False)
    await drain_owner_notices(timeout_s=5)
    assert told == [problem, "upstream", problem], (
        "neither kind mutes the other; a problem's streak is its run's own write, not the claim"
    )


@pytest.mark.parametrize("problem", ROUTINE_PROBLEMS)
def test_a_reported_problem_is_told_from_its_category_alone(problem: RoutineProblem) -> None:
    facts = owner_notice_facts(
        _row(),
        problem_reason(problem),
        platform="slack",
        agent_name="Analyst",
        channel_told=False,
        now=NOW,
        link=None,
    )
    title, body = owner_notice_card(facts)
    assert title == 'Your routine "Weekly readout" could not finish its task'
    happened, *rest = body.splitlines()
    assert happened.startswith("It ran <!date^") and happened.endswith("."), "when, then what"
    assert problem not in body and "problem" not in body, "never a code"
    assert facts.to_do in rest, "what to do"


def _call(name: str, arguments: dict[str, object], **fields: object) -> ToolUseBlock:
    via = name == "call_tool"
    return ToolUseBlock(
        kind="tool_use",
        id=f"tu_{len(arguments)}",
        type="agent.mcp_tool_use",
        name=name,
        input={"name": "report_routine_problem", "arguments": arguments} if via else arguments,
        mcp_server_name="daimon-mcp",
        status="complete",
        **fields,  # type: ignore[arg-type]
    )


def test_the_problem_is_read_from_the_runs_own_accepted_report() -> None:
    refused = _call("report_routine_problem", {"category": "missing_input"}, is_error=True)
    via_search = _call("call_tool", {"category": "blocked_access", "note": "x"})
    unknown = _call("report_routine_problem", {"category": "something_new"})
    assert reported_problem(None) is None
    assert reported_problem(TurnState(content=[refused])) is None, "a refused call is nothing"
    assert reported_problem(TurnState(content=[via_search])) == "blocked_access"
    assert reported_problem(TurnState(content=[via_search, unknown])) == "other", "the last"


async def test_a_finished_run_keeps_what_it_reported_and_its_owner_hears_once(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The result goes as it would; a failure keeps the problem's streak, a clean run ends it."""
    tenant = await make_tenant(db_session)
    row = await new_routine(db_session, tenant, created_by_user_id="123")
    await db_session.commit()
    told: list[str] = []

    async def notify(_row: RoutineRow, reason: str, _channel_told: bool) -> None:
        told.append(reason)

    async def run(problem: RoutineProblem | None) -> RoutineRow:
        async with db_session_factory() as s:
            claimed = await get_routine(s, row.id, tenant_id=tenant.id)
        assert claimed is not None
        store = RoutineFireStore(db_session_factory, claimed, notify)
        await store.finish(FireResult(tail="Partly done.", problem=problem))
        await drain_owner_notices(timeout_s=5)
        async with db_session_factory() as s:
            after = await get_routine(s, row.id, tenant_id=tenant.id)
        assert after is not None
        return after

    first = await run("partial_result")
    assert (first.last_problem, first.last_error, first.last_result_tail) == (
        "partial_result",
        None,
        "Partly done.",
    )
    async with db_session_factory() as s, s.begin():
        await record_failure(s, row.id, error="upstream", reason=TerminationReason.UPSTREAM)
    assert (await run("partial_result")).last_problem == "partial_result"
    assert (await run(None)).last_problem is None, "a run that reports nothing ends the streak"
    await run("blocked_access")
    assert told == [problem_reason("partial_result"), problem_reason("blocked_access")]


@pytest.mark.parametrize("between", ["another_claim", "an_edit"])
async def test_a_problem_is_told_only_when_its_recorded_result_starts_the_streak(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    between: str,
) -> None:
    """Two runs claimed from one snapshot, both reporting a problem, tell once; a result an
    edit made meanwhile rejects tells nothing and starts no streak."""
    tenant = await make_tenant(db_session)
    row = await new_routine(db_session, tenant, created_by_user_id="123")
    await db_session.commit()
    told: list[str] = []

    async def notify(_row: RoutineRow, reason: str, _channel_told: bool) -> None:
        told.append(reason)

    async with db_session_factory() as s:
        claimed = await get_routine(s, row.id, tenant_id=tenant.id)
    assert claimed is not None and claimed.last_problem is None
    runs = 2 if between == "another_claim" else 1
    if between == "an_edit":
        async with db_session_factory() as s, s.begin():
            await update_routine(s, row.id, tenant_id=tenant.id, name="Renamed")
    await asyncio.gather(
        *(
            RoutineFireStore(db_session_factory, claimed, notify).finish(
                FireResult(tail="Partly done.", problem="missing_input")
            )
            for _ in range(runs)
        )
    )
    await drain_owner_notices(timeout_s=5)

    async with db_session_factory() as s:
        after = await get_routine(s, row.id, tenant_id=tenant.id)
    assert after is not None
    if between == "another_claim":
        assert told == [problem_reason("missing_input")], "told once"
        assert after.last_problem == "missing_input"
    else:
        assert (told, after.last_problem) == ([], None), "the rejected result tells nothing"


async def test_the_notice_runs_outside_the_fire_and_shutdown_ends_it() -> None:
    """The fire returns at once and the notice holds none of its grant; a stalled notice
    is cancelled by the shutdown drain."""
    seen: list[object] = []
    started = asyncio.Event()

    async def notify(row: RoutineRow, reason: str, channel_told: bool) -> None:
        seen.append(current_intake_execution.get())
        started.set()
        await asyncio.Event().wait()

    token = current_intake_execution.set((uuid.uuid4(), uuid.uuid4()))
    try:
        tell_owner(notify, _row(), TerminationReason.UPSTREAM, channel_told=False)
    finally:
        current_intake_execution.reset(token)
    await asyncio.wait_for(started.wait(), timeout=5)
    await asyncio.wait_for(drain_owner_notices(timeout_s=0), timeout=5)
    assert seen == [None], "the notice runs without the fire's execution grant"
