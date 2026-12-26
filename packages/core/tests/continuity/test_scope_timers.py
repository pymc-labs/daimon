"""A due timer in a private DM or channel scope runs through `dispatch_scope_timer`.

Every outcome settles or releases the row; nothing is left to defer forever.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core.anthropic_guard import AnthropicDisabled
from daimon.core.bot_access import BotAccessUnavailable
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.scope_timers import dispatch_scope_timer
from daimon.core.continuity.wakes import WAKE_MAX_ATTEMPTS, enqueue_wake
from daimon.core.errors import DaimonError
from daimon.core.ops_events import drain_ops_events
from daimon.core.stores.domain import ContinuationReason, TaskContinuationRow
from daimon.core.stores.ops_events import list_issue_groups
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn.errors import (
    AdmissionDenied,
    SessionBusyError,
    SessionPreparationFailed,
    TurnNotStarted,
)
from daimon.testing.factories import make_account, make_tenant
from mux.errors import ProviderError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..shared_fakes import wake_origin


async def _seed(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    reason: ContinuationReason = "timer",
    note: str = "stretch your legs",
) -> TaskContinuationRow:
    async with sessionmaker.begin() as session:
        tenant = await make_tenant(session)
    request = ContinuationRequest(
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="dm",
        thread_id=f"dm:{uuid.uuid4()}",
        requester_account_id=uuid.uuid4(),
        requester_external_user_id="555",
        target_ma_agent_id="ag_target",
        target_name="target-agent",
        requested_work=note,
        reason=reason,
        idempotency_key=uuid.uuid4(),
    )
    await enqueue_wake(sessionmaker, request, available_at=datetime.now(UTC) - timedelta(seconds=1))
    return await _read(sessionmaker, request.idempotency_key)


async def _read(
    sessionmaker: async_sessionmaker[AsyncSession], key: uuid.UUID
) -> TaskContinuationRow:
    async with sessionmaker() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None
    return row


async def test_a_dm_timer_runs_with_its_note_and_is_delivered(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    row = await _seed(db_session_factory, note="stretch your legs")
    seeds: list[str] = []

    async def run(_row: TaskContinuationRow, seed: str) -> None:
        seeds.append(seed)

    await dispatch_scope_timer(db_session_factory, row, run_timer=run)

    assert len(seeds) == 1
    assert "stretch your legs" in seeds[0]
    assert " UTC" not in seeds[0], "an imported timer has no set time to show"
    settled = await _read(db_session_factory, row.idempotency_key)
    assert settled.status == "delivered"


async def test_a_scope_timer_names_the_turn_it_starts(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The turn's origin id is the running row's `lease_owner`, as on the thread path."""
    row = await _seed(db_session_factory)
    async with db_session_factory.begin() as session:
        account = await make_account(session, tenant=await get_tenant(session, row.tenant_id))
    bound: list[tuple[str, str | None]] = []

    async def run(_row: TaskContinuationRow, _seed: str) -> None:
        async with wake_origin(db_session_factory, row, account.id) as origin:
            running = await _read(db_session_factory, row.idempotency_key)
            bound.append((origin.id.hex, running.lease_owner))

    await dispatch_scope_timer(db_session_factory, row, run_timer=run)
    assert len(bound) == 1 and bound[0][0] == bound[0][1]


async def test_a_second_dispatch_of_a_settled_timer_does_not_run_it_again(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    row = await _seed(db_session_factory)
    calls = 0

    async def run(_row: TaskContinuationRow, _seed: str) -> None:
        nonlocal calls
        calls += 1

    await dispatch_scope_timer(db_session_factory, row, run_timer=run)
    await dispatch_scope_timer(db_session_factory, row, run_timer=run)

    assert calls == 1


async def _wake_issues(
    sessionmaker: async_sessionmaker[AsyncSession], row: TaskContinuationRow
) -> list[tuple[str, str | None, str]]:
    await drain_ops_events()
    async with sessionmaker() as session:
        groups = await list_issue_groups(
            session, tenant_id=row.tenant_id, since=datetime.now(UTC) - timedelta(hours=1)
        )
    return [(g.latest.code, g.latest.reason, g.latest.severity) for g in groups]


@pytest.mark.parametrize(
    ("error", "reason", "issue"),
    [
        (
            AdmissionDenied(reason="invoker_not_allowed"),
            "admission_denied:invoker_not_allowed",
            ("admission_denied:invoker_not_allowed", "warning"),
        ),
        (
            SessionPreparationFailed(reasons=("x",), stage="s", retry_after=datetime.now(UTC)),
            None,
            ("blocked_preparation_failed", "error"),
        ),
        (TurnNotStarted("stopped"), "not_started:stopped", ("not_started:stopped", "warning")),
        (DaimonError("boom"), "dispatch_failed", ("DaimonError", "error")),
        (
            ProviderError("overloaded", retryable=True),
            "dispatch_failed",
            ("ProviderError", "error"),
        ),
    ],
)
async def test_a_refused_dm_timer_settles_skipped_and_never_retries(
    db_session_factory: async_sessionmaker[AsyncSession],
    error: Exception,
    reason: str | None,
    issue: tuple[str, str],
) -> None:
    row = await _seed(db_session_factory)

    async def run(_row: TaskContinuationRow, _seed: str) -> None:
        raise error

    await dispatch_scope_timer(db_session_factory, row, run_timer=run)

    settled = await _read(db_session_factory, row.idempotency_key)
    assert settled.status == "skipped"
    if reason is not None:
        assert settled.skip_reason == reason
    assert await _wake_issues(db_session_factory, row) == [("wake.failed", *issue)], (
        "every failed skip is an issue, at the severity of its reason"
    )


@pytest.mark.parametrize(
    "error",
    [
        AdmissionDenied(reason="backend_unsupported", cause="provider_busy"),
        AdmissionDenied(reason="backend_unsupported", cause="provider_cooling"),
        AdmissionDenied(reason="backend_unsupported", cause="harness_unreachable"),
    ],
)
async def test_a_timer_with_a_temporary_refusal_is_offered_again(
    db_session_factory: async_sessionmaker[AsyncSession], error: AdmissionDenied
) -> None:
    row = await _seed(db_session_factory)

    async def run(_row: TaskContinuationRow, _seed: str) -> None:
        raise error

    await dispatch_scope_timer(db_session_factory, row, run_timer=run)

    again = await _read(db_session_factory, row.idempotency_key)
    assert again.status == "pending", "a refusal that clears by itself must not drop the timer"
    assert again.available_at is not None and again.available_at > datetime.now(UTC)


@pytest.mark.parametrize(
    ("error", "settled"),
    [
        (
            AdmissionDenied(reason="backend_unsupported", cause="harness_unreachable"),
            "admission_denied:backend_unsupported",
        ),
        (
            ProviderError("upstream", retryable=True, native_code="harness_unreachable"),
            "dispatch_failed",
        ),
    ],
)
async def test_a_timer_whose_harness_stays_away_settles_after_a_day(
    db_session_factory: async_sessionmaker[AsyncSession], error: Exception, settled: str
) -> None:
    row = await _seed(db_session_factory)
    due = row.available_at
    assert due is not None

    async def run(_row: TaskContinuationRow, _seed: str) -> None:
        raise error

    for hours, status in ((0, "pending"), (12, "pending"), (23, "pending"), (24, "skipped")):
        instant = due + timedelta(hours=hours)
        await dispatch_scope_timer(db_session_factory, row, run_timer=run, now=lambda: instant)  # noqa: B023
        row = await _read(db_session_factory, row.idempotency_key)
        assert (row.status, hours) == (status, hours)
    assert row.skip_reason == settled
    assert [issue[0] for issue in await _wake_issues(db_session_factory, row)] == ["wake.failed"]


@pytest.mark.parametrize("reason", ["timer", "watch_report"])
async def test_a_timer_or_report_settles_after_repeated_membership_failures(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    reason: ContinuationReason,
) -> None:
    from unittest.mock import AsyncMock

    from daimon.core.continuity import watch_reports

    row = await _seed(db_session_factory, reason=reason)
    if reason == "watch_report":
        monkeypatch.setattr(watch_reports, "watch_seed", AsyncMock(return_value="report"))
    tried = 0

    async def run(_row: TaskContinuationRow, _seed: str) -> None:
        nonlocal tried
        tried += 1
        raise AdmissionDenied(reason="membership_unavailable")

    for attempt in range(1, WAKE_MAX_ATTEMPTS + 1):
        instant = row.available_at
        assert instant is not None
        clock = lambda instant=instant: instant  # noqa: E731
        if reason == "timer":
            await dispatch_scope_timer(db_session_factory, row, run_timer=run, now=clock)
        else:
            await watch_reports.dispatch_watch_report(
                db_session_factory, row, run_report=run, now=clock
            )
        row = await _read(db_session_factory, row.idempotency_key)
        assert (row.attempts, tried) == (attempt, attempt)
        if attempt < WAKE_MAX_ATTEMPTS:
            assert row.status == "pending"
            assert row.available_at is not None and row.available_at > instant
    assert (row.status, row.skip_reason) == ("skipped", "admission_denied:membership_unavailable")


async def test_a_timer_that_hit_a_full_queue_is_offered_again(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    row = await _seed(db_session_factory)

    async def run(_row: TaskContinuationRow, _seed: str) -> None:
        raise TurnNotStarted("queue_full")

    await dispatch_scope_timer(db_session_factory, row, run_timer=run)

    again = await _read(db_session_factory, row.idempotency_key)
    assert again.status == "pending"
    assert again.available_at is not None and again.available_at > datetime.now(UTC)


async def test_a_busy_session_refunds_the_attempt_and_defers(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    row = await _seed(db_session_factory)
    retry_after = datetime.now(UTC) + timedelta(minutes=3)

    async def run(_row: TaskContinuationRow, _seed: str) -> None:
        raise SessionBusyError(pending_reasons=("timer",), retry_after=retry_after)

    await dispatch_scope_timer(db_session_factory, row, run_timer=run)

    again = await _read(db_session_factory, row.idempotency_key)
    assert again.status == "pending"
    assert again.available_at is not None and again.available_at >= retry_after
    assert again.attempts == row.attempts


async def test_a_disabled_provider_settles_the_timer(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    row = await _seed(db_session_factory)

    async def run(_row: TaskContinuationRow, _seed: str) -> None:
        raise AnthropicDisabled("off")

    await dispatch_scope_timer(db_session_factory, row, run_timer=run)

    again = await _read(db_session_factory, row.idempotency_key)
    assert again.status == "skipped", "a timer Anthropic refuses is never offered again"
    assert await _wake_issues(db_session_factory, row) == [
        ("wake.failed", "provider_guard_denied", "warning")
    ]


async def test_only_timers_run_in_a_dm_scope(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    row = await _seed(db_session_factory, reason="task_handoff")

    async def run(_row: TaskContinuationRow, _seed: str) -> None:
        raise AssertionError("must not run")

    with pytest.raises(ValueError, match="timers"):
        await dispatch_scope_timer(db_session_factory, row, run_timer=run)


async def test_a_timer_for_a_channel_the_bot_cannot_reach_waits_without_costing_an_attempt(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    row = await _seed(db_session_factory)

    async def run(_row: TaskContinuationRow, _seed: str) -> None:
        raise BotAccessUnavailable

    await dispatch_scope_timer(db_session_factory, row, run_timer=run)

    again = await _read(db_session_factory, row.idempotency_key)
    assert again.status == "pending" and again.attempts == row.attempts
    assert again.available_at is not None
    assert again.available_at > datetime.now(UTC) + timedelta(minutes=10)
