"""A routine's owner is told of a failure once per failing streak, from fixed facts only."""

import asyncio
import uuid
from datetime import UTC, datetime

import pytest
from daimon.core.lead_intake_execution import current_intake_execution
from daimon.core.routine_owner_notice import (
    owner_notice_card,
    owner_notice_facts,
    owner_notice_prompt,
)
from daimon.core.scheduler import drain_owner_notices, tell_owner
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import INTERRUPTED_ERROR
from daimon.core.turn.termination import TerminationReason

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
