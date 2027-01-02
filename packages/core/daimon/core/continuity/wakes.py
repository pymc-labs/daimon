"""The durable wake queue: run a turn in an existing thread, later, at most once.

A wake is a `task_continuations` row with a lease. Anything that wants a turn
to happen in a thread without a person asking for it again — a timer, a
finished background job — enqueues one and stops there. Running it is the
chat adapter's job, through the same admit → bind → run path a mention takes,
because only the adapter holds the platform client and the turn lifecycle.

The ladder, every step one conditional UPDATE:

- `enqueue_wake` writes `pending` with `available_at`.
- `claim_wake` takes it with an owner and a lease (`WAKE_CLAIM_LEASE`).
- `start_wake` commits the fence right before the turn begins; `keep_wake`
  renews the lease while the turn runs, however long its time limit.
- `settle_wake` / `release_wake` close it out or hand it back.

Why the fence: a process can die after its turn became visible and before it
recorded that. Its lease then expires with nothing to say which side it died
on. So an expired claim is taken over only while `started_at` is NULL — the
turn cannot have begun — and one that had started is settled
`skipped/interrupted` by `abandon_interrupted_wakes` rather than run twice.
Lease expiry retries; the retry is never blind.

Delivery is a per-adapter hook: `run_wake_poller` asks the adapter to open each
thread with due work (`WakeOpener`), and the adapter runs its normal
continuation dispatch there. An adapter that registers no opener simply leaves
its rows pending, which is the safe default.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Final, Literal

import structlog
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.errors import TurnError
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.stores.domain import TaskContinuationRow
from daimon.core.stores.task_continuations import (
    abandon_interrupted_wake_rows,
    cancel_wake_row,
    claim_wake_row,
    defer_wake_rows,
    list_dispatchable_continuations,
    list_due_wake_rows,
    record_continuation,
    release_wake_row,
    renew_wake_row,
    settle_wake_row,
    start_wake_row,
)
from daimon.core.stores.watches import forget_delivery_session
from daimon.core.turn.errors import HARNESS_BUSY, HARNESS_UNREACHABLE, AdmissionDenied
from daimon.core.turn_origin import wake_turn
from mux.errors import ProviderError
from pydantic import BaseModel, ConfigDict
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

__all__ = [
    "WAKE_CLAIM_LEASE",
    "WAKE_MAX_ATTEMPTS",
    "WAKE_POLL_INTERVAL_S",
    "WAKE_RENEW_INTERVAL",
    "WAKE_RETRY_DELAY",
    "WAKE_RUN_LEASE",
    "WAKE_UNAVAILABLE_DELAY",
    "WakeClaim",
    "WakeOpener",
    "WakeThread",
    "abandon_interrupted_wakes",
    "busy_retry_at",
    "cancel_wake",
    "claim_wake",
    "enqueue_wake",
    "is_transient_denial",
    "keep_wake",
    "list_dispatchable_wakes",
    "list_due_wake_threads",
    "poll_wakes_once",
    "release_wake",
    "retry_admission_denial",
    "retry_unsent",
    "run_wake_poller",
    "settle_wake",
    "skip_thread_wakes",
    "start_wake",
]

#: How long a claim may sit before its turn starts. Covers the decision reads
#: and the platform history fetch, nothing slow.
WAKE_CLAIM_LEASE: Final[timedelta] = timedelta(minutes=5)

#: The lease once the fence is committed. The running process renews it every
#: `WAKE_RENEW_INTERVAL`, so a turn runs to its time limit while a row whose process
#: died settles `interrupted` within this, never re-run.
WAKE_RUN_LEASE: Final[timedelta] = timedelta(minutes=5)

#: How often a running turn renews its lease; a few missed renewals still hold it.
WAKE_RENEW_INTERVAL: Final[timedelta] = timedelta(minutes=1)

#: Claims per row. Crashes and bounded retries spend a claim. A busy thread
#: or provider refunds its claim so the wake can keep waiting.
WAKE_MAX_ATTEMPTS: Final[int] = 5

#: How far a released wake is pushed back — long enough for the turn that
#: blocked it to finish.
WAKE_RETRY_DELAY: Final[timedelta] = timedelta(seconds=30)

#: How long after its first claim a wake keeps waiting for a provider or harness that refuses it.
WAKE_WAIT_LIMIT: Final[timedelta] = timedelta(days=1)

#: How far a thread the adapter could not open is pushed back, so the poll
#: moves on to other threads instead of offering the same ones every time.
WAKE_UNAVAILABLE_DELAY: Final[timedelta] = timedelta(minutes=5)

WAKE_POLL_INTERVAL_S: Final[float] = 15.0

_POLL_BATCH: Final[int] = 100


class WakeClaim(BaseModel):
    """Proof of holding one row's lease. Every later write is guarded on `owner`."""

    model_config = ConfigDict(frozen=True)

    idempotency_key: uuid.UUID
    owner: str
    attempts: int


class WakeThread(BaseModel):
    """A thread with due wake work, addressed the way an adapter opens it.

    `requester_account_id` is the oldest due row's requester, for adapters
    that read the thread's live session per account before dispatching.
    """

    model_config = ConfigDict(frozen=True)

    tenant_id: uuid.UUID
    platform: str
    parent_channel_id: str
    thread_id: str
    requester_account_id: uuid.UUID


#: The adapter hook: start the adapter's continuation dispatch in this thread.
#: Should spawn the dispatch and return, so one long turn does not hold up the
#: poll; the dispatch must take the thread's turn guard. Returns True when the
#: dispatch was started (or the thread was settled with `skip_thread_wakes`
#: because it is gone), False when the thread could not be opened this time —
#: no token, archived workspace, a platform error. A False (or a raise) pushes
#: the thread's rows back by `WAKE_UNAVAILABLE_DELAY`.
WakeOpener = Callable[[WakeThread], Awaitable[bool]]


async def _record_wake(
    session: AsyncSession, request: ContinuationRequest, *, available_at: datetime
) -> None:
    await record_continuation(
        session,
        tenant_id=request.tenant_id,
        platform=request.platform,
        parent_channel_id=request.parent_channel_id,
        thread_id=request.thread_id,
        requester_account_id=request.requester_account_id,
        requester_external_user_id=request.requester_external_user_id,
        target_ma_agent_id=request.target_ma_agent_id,
        target_name=request.target_name,
        reason=request.reason,
        attended=request.attended,
        idempotency_key=request.idempotency_key,
        requested_work=request.requested_work,
        available_at=available_at,
    )


async def enqueue_wake(
    sessionmaker: async_sessionmaker[AsyncSession] | AsyncSession,
    request: ContinuationRequest,
    *,
    available_at: datetime,
) -> None:
    """Queue work, using an existing transaction when supplied.

    A factory retains the existing independent commit. A session must already
    hold a transaction: its owning state transition commits or rolls back both
    that transition and the wake, with no commit inside this function.
    """
    if isinstance(sessionmaker, AsyncSession):
        if not sessionmaker.in_transaction():
            raise ValueError("Enqueuing with a session requires an active transaction")
        await _record_wake(sessionmaker, request, available_at=available_at)
        return
    async with sessionmaker.begin() as session:
        await _record_wake(session, request, available_at=available_at)


# A finite timestamp avoids asyncpg's special infinity/datetime.max conversion.
_UNREADY_AT: Final = datetime(9999, 1, 1, tzinfo=UTC)


async def claim_wake(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    idempotency_key: uuid.UUID,
    now: datetime,
    may_start: Callable[[], bool] | None = None,
) -> WakeClaim | None:
    """Claim a due row, or take over an expired unstarted claim; None if neither.

    Each call gets its own transaction and a fresh owner, so two dispatchers —
    in one process or two — race on the row lock and exactly one wins. `may_start` is asked
    under that lock; on a no the claim is taken back with its transaction.
    """
    owner = uuid.uuid4().hex
    async with sessionmaker.begin() as session:
        row = await claim_wake_row(
            session,
            idempotency_key=idempotency_key,
            owner=owner,
            now=now,
            lease=WAKE_CLAIM_LEASE,
            max_attempts=WAKE_MAX_ATTEMPTS,
        )
        if row is None:
            return None
        if may_start is not None and not may_start():
            await session.rollback()
            return None
    return WakeClaim(idempotency_key=idempotency_key, owner=owner, attempts=row.attempts)


async def start_wake(
    sessionmaker: async_sessionmaker[AsyncSession],
    claim: WakeClaim,
    *,
    now: datetime,
    may_start: Callable[[], bool] | None = None,
) -> bool:
    """Commit the fence before the turn's first visible effect.

    False means another dispatcher took the row over, or that `may_start`, asked under the
    row's lock, said no; the caller must stop without touching the thread.
    """
    async with sessionmaker.begin() as session:
        started = await start_wake_row(
            session,
            idempotency_key=claim.idempotency_key,
            owner=claim.owner,
            now=now,
            lease=WAKE_RUN_LEASE,
        )
        if started and may_start is not None and not may_start():
            await session.rollback()
            return False
        return started


#: Skips nobody is waiting on: a newer request, a changed target, save-only work.
_NOT_FAILURES: Final = frozenset(
    {"skip_save_only", "skip_superseded", "history_cap", "skip_target_changed", "skip_turn_running"}
)
#: Reasons a person, a policy or an operator caused rather than a fault: warnings.
_WARNINGS: Final = ("not_started:", "admission_denied:", "provider_guard_denied", "thread_")


def wake_failure_severity(reason: str) -> Literal["error", "warning"]:
    """The design's severity per reason: faults are errors, refusals and stops warnings."""
    return "warning" if reason.startswith(_WARNINGS) else "error"


def report_wake_failed(
    sm: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID | None,
    kind: str | None,
    reason: str,
    *,
    thread_id: str | None = None,
    logged: bool = False,
) -> None:
    """Record a wake that will not run; the caller logs its own line unless `logged`."""
    report_ops_event(
        sm,
        OpsEvent(
            "wake.failed",
            tenant_id,
            reason=reason,
            severity=wake_failure_severity(reason),
            thread_id=thread_id,
            subject_key=kind,
        ),
        logged=logged,
    )


@asynccontextmanager
async def keep_wake(
    sessionmaker: async_sessionmaker[AsyncSession],
    claim: WakeClaim,
    *,
    now: Callable[[], datetime],
    tenant_id: uuid.UUID | None = None,
    kind: str | None = None,
) -> AsyncIterator[None]:
    """Renew a started wake's lease while its turn runs, and stop when it ends.

    The turn's origin is bound to the claim (`daimon.core.turn_origin.wake_turn`).
    `tenant_id` and `kind` only label the log line when the lease is lost."""

    async def renew() -> None:
        while True:
            await asyncio.sleep(WAKE_RENEW_INTERVAL.total_seconds())
            try:
                async with sessionmaker.begin() as session:
                    held = await renew_wake_row(
                        session,
                        idempotency_key=claim.idempotency_key,
                        owner=claim.owner,
                        now=now(),
                        lease=WAKE_RUN_LEASE,
                    )
            except SQLAlchemyError:
                # Retried next interval; the lease outlasts a few misses.
                log.warning(
                    "wake.renew_failed", idempotency_key=str(claim.idempotency_key), exc_info=True
                )
                continue
            if not held:
                # Cancelled or settled elsewhere: this turn's settle write is refused too.
                log.warning(
                    "wake.lease_lost",
                    idempotency_key=str(claim.idempotency_key),
                    tenant_id=str(tenant_id) if tenant_id is not None else None,
                    kind=kind,
                )
                report_wake_failed(sessionmaker, tenant_id, kind, "lease_lost")
                return

    renewer = asyncio.create_task(renew())
    try:
        with wake_turn(claim.owner):
            yield
    finally:
        renewer.cancel()
        await asyncio.wait([renewer])
        if not renewer.cancelled() and (error := renewer.exception()) is not None:
            log.error(
                "wake.renewer_crashed", idempotency_key=str(claim.idempotency_key), exc_info=error
            )


async def settle_wake(
    sessionmaker: async_sessionmaker[AsyncSession],
    claim: WakeClaim,
    *,
    status: Literal["delivered", "skipped"],
    now: datetime,
    skip_reason: str | None = None,
    row: TaskContinuationRow | None = None,
    error_class: str | None = None,
) -> bool:
    """Close out a claim; False when it had already been taken over.

    A skip of `row` that is a failure is reported as `wake.failed`, under `error_class`
    when an exception ended it, else its skip reason."""
    async with sessionmaker.begin() as session:
        settled = await settle_wake_row(
            session,
            idempotency_key=claim.idempotency_key,
            owner=claim.owner,
            status=status,
            now=now,
            skip_reason=skip_reason,
        )
    if not settled:
        log.warning("wake.settle_lost_claim", idempotency_key=str(claim.idempotency_key))
    elif row is not None and status == "skipped" and skip_reason not in _NOT_FAILURES:
        report_wake_failed(
            sessionmaker,
            row.tenant_id,
            row.reason,
            error_class or skip_reason or "skipped",
            thread_id=row.thread_id,
            logged=True,
        )
    return settled


async def release_wake(
    sessionmaker: async_sessionmaker[AsyncSession],
    claim: WakeClaim,
    *,
    retry_at: datetime | None,
    refund: bool = True,
) -> bool:
    """Hand a claim back when the caller KNOWS its turn did not run.

    The thread was busy, the session could not be bound: the row goes back to
    `pending` and the claim is refunded, so waiting never counts against
    `WAKE_MAX_ATTEMPTS`. `retry_at` is when a wake is offered again; None
    leaves `available_at` alone, which keeps a handoff (NULL) waiting for the
    next turn in its thread, as it did before the wake queue. False when the
    claim had already been lost. `refund=False` leaves the claim counted.
    """
    async with sessionmaker.begin() as session:
        return await release_wake_row(
            session,
            idempotency_key=claim.idempotency_key,
            owner=claim.owner,
            retry_at=retry_at,
            refund=refund,
        )


def is_transient_denial(denied: AdmissionDenied) -> bool:
    """Whether a retry can clear this refusal."""
    return denied.reason == "membership_unavailable" or (
        denied.reason == "backend_unsupported"
        and denied.cause in ("provider_busy", "provider_cooling", HARNESS_UNREACHABLE)
    )


def _waited_out(row: TaskContinuationRow, now: datetime) -> bool:
    """Whether a wake has waited `WAKE_WAIT_LIMIT`. A handoff waits for its thread's next turn."""
    return (
        row.available_at is not None
        and row.claimed_at is not None
        and now - row.claimed_at >= WAKE_WAIT_LIMIT
    )


async def retry_unsent(
    sessionmaker: async_sessionmaker[AsyncSession],
    claim: WakeClaim,
    row: TaskContinuationRow,
    error: Exception,
    *,
    now: Callable[[], datetime],
) -> bool:
    """Release a timer or a report whose turn ended before its harness was sent anything, else
    False, as once it waited `WAKE_WAIT_LIMIT`. Such a turn shows nobody its failure, unlike one
    with a card in a thread."""
    cause = error.cause if isinstance(error, TurnError) else error
    if not isinstance(cause, ProviderError) or cause.native_code not in (
        HARNESS_BUSY,
        HARNESS_UNREACHABLE,
    ):
        return False
    if _waited_out(row, now()):
        return False
    async with sessionmaker.begin() as session:
        if await release_wake_row(
            session,
            idempotency_key=claim.idempotency_key,
            owner=claim.owner,
            retry_at=busy_retry_at(row, now=now()),
        ):
            await forget_delivery_session(session, claim.idempotency_key)
    return True


async def retry_admission_denial(
    sessionmaker: async_sessionmaker[AsyncSession],
    claim: WakeClaim,
    row: TaskContinuationRow,
    denied: AdmissionDenied,
    *,
    now: Callable[[], datetime],
) -> bool:
    """Release a retryable refusal, or let the caller settle an exhausted wake."""
    if denied.send_attempted or not is_transient_denial(denied) or _waited_out(row, now()):
        return False
    refund = denied.reason != "membership_unavailable"
    if not refund and claim.attempts >= WAKE_MAX_ATTEMPTS:
        return False
    await release_wake(sessionmaker, claim, retry_at=busy_retry_at(row, now=now()), refund=refund)
    return True


def busy_retry_at(
    row: TaskContinuationRow,
    *,
    now: datetime,
    not_before: datetime | None = None,
    delay: timedelta = WAKE_RETRY_DELAY,
) -> datetime | None:
    """When a row released because its thread was busy is offered again.

    A wake is retried by the poller after `delay` (`WAKE_RETRY_DELAY` unless the wait is
    longer), or at the busy session's own `retry_after` (`not_before`) if that is later.
    A handoff (no `available_at`) keeps waiting for the next turn in its thread.
    """
    if row.available_at is None:
        return None
    retry_at = now + delay
    return retry_at if not_before is None else max(retry_at, not_before)


async def cancel_wake(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    idempotency_key: uuid.UUID,
) -> bool:
    """Withdraw a pending wake; False once it is claimed, settled or not this tenant's."""
    async with sessionmaker.begin() as session:
        return await cancel_wake_row(session, tenant_id=tenant_id, idempotency_key=idempotency_key)


async def list_dispatchable_wakes(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    now: datetime,
) -> list[TaskContinuationRow]:
    """What a dispatcher in this thread may claim now, oldest first."""
    async with sessionmaker() as session:
        return await list_dispatchable_continuations(
            session,
            tenant_id=tenant_id,
            platform=platform,
            thread_id=thread_id,
            now=now,
            max_attempts=WAKE_MAX_ATTEMPTS,
        )


async def skip_thread_wakes(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    thread: WakeThread,
    reason: str,
    now: datetime,
) -> list[TaskContinuationRow]:
    """Settle every due wake in a thread the adapter can no longer reach; the settled rows.

    For a thread that is gone or forbidden — not for a transient platform
    error, which should leave the rows for the next poll. Each row is claimed
    first, so a row another process is running is left alone.
    """
    skipped: list[TaskContinuationRow] = []
    for row in await list_dispatchable_wakes(
        sessionmaker,
        tenant_id=thread.tenant_id,
        platform=thread.platform,
        thread_id=thread.thread_id,
        now=now,
    ):
        claim = await claim_wake(sessionmaker, idempotency_key=row.idempotency_key, now=now)
        if claim is None:
            continue
        if await settle_wake(
            sessionmaker, claim, status="skipped", now=now, skip_reason=reason, row=row
        ):
            skipped.append(row)
    return skipped


async def abandon_interrupted_wakes(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: str,
    now: datetime,
) -> list[TaskContinuationRow]:
    """Settle expired claims that must not run again (started, or out of attempts)."""
    async with sessionmaker.begin() as session:
        rows = await abandon_interrupted_wake_rows(
            session, platform=platform, now=now, max_attempts=WAKE_MAX_ATTEMPTS
        )
    for row in rows:
        log.warning(
            "wake.abandoned",
            idempotency_key=str(row.idempotency_key),
            tenant_id=str(row.tenant_id),
            kind=row.reason,
            thread_id=row.thread_id,
            skip_reason=row.skip_reason,
        )
        report_wake_failed(
            sessionmaker, row.tenant_id, row.reason, "abandoned", thread_id=row.thread_id
        )
    return rows


async def list_due_wake_threads(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: str,
    now: datetime,
) -> list[WakeThread]:
    """Threads with a due wake or an expired unstarted claim, one entry each."""
    async with sessionmaker() as session:
        rows = await list_due_wake_rows(
            session,
            platform=platform,
            now=now,
            max_attempts=WAKE_MAX_ATTEMPTS,
            limit=_POLL_BATCH,
        )
    threads: dict[tuple[uuid.UUID, str], WakeThread] = {}
    for row in rows:
        threads.setdefault(
            (row.tenant_id, row.thread_id),
            WakeThread(
                tenant_id=row.tenant_id,
                platform=row.platform,
                parent_channel_id=row.parent_channel_id,
                thread_id=row.thread_id,
                requester_account_id=row.requester_account_id,
            ),
        )
    return list(threads.values())


async def poll_wakes_once(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: str,
    open_thread: WakeOpener,
    now: datetime,
) -> int:
    """One poll: settle what must not re-run, then open every thread with due work.

    Returns how many threads were opened. A thread whose opener returns False
    or raises is pushed back by `WAKE_UNAVAILABLE_DELAY`, so the next poll's
    batch reaches threads behind it; its rows are retried after that.
    """
    await abandon_interrupted_wakes(sessionmaker, platform=platform, now=now)
    threads = await list_due_wake_threads(sessionmaker, platform=platform, now=now)
    opened = 0
    for thread in threads:
        try:
            ok = await open_thread(thread)
        except Exception:
            log.exception("wake.open_thread_failed", thread_id=thread.thread_id)
            ok = False
        if ok:
            opened += 1
            continue
        async with sessionmaker.begin() as session:
            await defer_wake_rows(
                session,
                tenant_id=thread.tenant_id,
                platform=platform,
                thread_id=thread.thread_id,
                now=now,
                retry_at=now + WAKE_UNAVAILABLE_DELAY,
                max_attempts=WAKE_MAX_ATTEMPTS,
            )
    return opened


async def run_wake_poller(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: str,
    open_thread: WakeOpener,
    should_stop: Callable[[], bool],
    interval_s: float = WAKE_POLL_INTERVAL_S,
) -> None:
    """Poll forever (until `should_stop`), one `poll_wakes_once` per interval."""
    while not should_stop():
        try:
            await poll_wakes_once(
                sessionmaker, platform=platform, open_thread=open_thread, now=datetime.now(UTC)
            )
        except Exception:
            log.exception("wake.poll_failed", platform=platform)
        await asyncio.sleep(interval_s)
