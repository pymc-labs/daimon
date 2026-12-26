"""Routine dispatch and task ownership. Process lifecycle lives in adapters/scheduler/."""

from __future__ import annotations

import asyncio
import contextvars
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Final

import structlog
from daimon.core.config import Settings
from daimon.core.fire.failure import record_fire_error, report_failure
from daimon.core.fire.run import Dispatch, UnconfirmedWrite
from daimon.core.fire.run import fire as fire_guarded
from daimon.core.fire.store import SLOT_GIVEN_BACK, Fence, FireResult, FireStatus
from daimon.core.fire.subject import routine_subject
from daimon.core.ids import generate_request_id
from daimon.core.lead_intake_execution import WorkflowExecution, current_intake_execution
from daimon.core.observability import capture_exception_with_scope
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.routine_delivery import (
    lapsed_role_card,
    record_routine_failure,
    routine_agent_name,
)
from daimon.core.routine_owner_notice import problem_of, problem_reason
from daimon.core.routine_sandbox import RoutineSandbox, routine_sandbox
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.lead_intake import (
    bind_routine_execution,
    configured_routines,
    retire_routine_execution,
    routine_execution,
)
from daimon.core.stores.routines import (
    INTERRUPTED_ERROR,
    advance_stale,
    claim_due_fireable,
    complete_claim,
    lock_unfinished_claim,
    pause_for_lapsed_role,
    record_cut_unless_given_back,
    record_result,
    recover_interrupted_completion,
    release_claimed_slot,
    release_unstarted_slot,
    skip_slots_during_fire,
    update_routine_agent_id,
)
from daimon.core.turn.termination import TerminationReason
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session

log = structlog.get_logger(__name__)


FireFn = Callable[[RoutineRow], Awaitable[None]]
# The adapter builds its result store inside the dispatched turn.
_completion_clock: contextvars.ContextVar[Callable[[], datetime] | None] = contextvars.ContextVar(
    "routine_completion_clock", default=None
)
#: Tells a routine's owner that a run failed: the routine, why (a `TerminationReason` or a
#: refusal's fixed word), and whether its channel was told.
OwnerNotifier = Callable[[RoutineRow, str, bool], Awaitable[None]]


_NOTICES: set[asyncio.Task[None]] = set()
#: How long a shutdown waits to give a slot back, then to record the run as cut short
#: (`_record_cut_unless_given_back`). Past both, two log lines are what is left.
SLOT_RELEASE_TIMEOUT_S: Final = 1.0
CUT_RECORD_TIMEOUT_S: Final = 1.0
#: How long a fire waits to read its routine's revision before it fires with none
#: (`RoutineFireStore._claimed_revision`): one lookup by key, outside the turn's own bound.
#: A fire with none is placed nowhere for its whole run, so the bound is wide enough that only
#: a database that is not answering reaches it; a busy one, waiting on a connection, does not.
REVISION_READ_S: Final = 5.0


def starts_streak(row: RoutineRow, reason: str) -> bool:
    """Whether its owner hears of this failure: nothing failed before it, or only an update
    cut the last run short. A cut starts no streak, so the next real failure is still told,
    and a cut in a failing streak, or after another cut, is not. A problem the run reported
    (`problem_reason`) has its own streak, so neither kind mutes the other. Its run's own
    write starts it (`record_result`), not `row` as claimed: a streak may end mid-run."""
    if problem_of(reason) is not None:
        return True
    if row.last_error is None:
        return True
    return row.last_error == INTERRUPTED_ERROR and reason != TerminationReason.INTERRUPTED


def tell_owner(
    notify: OwnerNotifier | None,
    row: RoutineRow,
    reason: str | None,
    *,
    channel_told: bool,
) -> None:
    """Tell the owner of a failed run, once per failing streak, as the channel notice is.

    `row` is the routine as claimed, so `starts_streak` reads its last error. `reason` None
    (a fire that did not run on purpose) tells nobody. The notice runs as its own task, in
    a fresh context: never inside the fire's slot, timeout, grant or observation, so a slow
    notice stalls no routine. `drain_owner_notices` ends them.
    """
    if notify is None or reason is None or not starts_streak(row, reason):
        return
    task = asyncio.create_task(
        _notify(notify, row, reason, channel_told),
        name="routine.owner_notice",
        context=contextvars.Context(),
    )
    _NOTICES.add(task)
    task.add_done_callback(_NOTICES.discard)


async def _notify(notify: OwnerNotifier, row: RoutineRow, reason: str, channel_told: bool) -> None:
    try:
        await notify(row, reason, channel_told)
    except Exception as exc:
        # Boundary: the failure is already recorded; telling the owner must not undo that.
        log.warning(
            "routine.owner_notice_unhandled", routine_id=str(row.id), error_class=type(exc).__name__
        )


async def drain_owner_notices(timeout_s: float) -> None:
    """Shutdown/test barrier: let running owner notices finish, then cancel what is left."""
    loop = asyncio.get_running_loop()
    if tasks := [task for task in _NOTICES if task.get_loop() is loop]:
        _, late = await asyncio.wait(tasks, timeout=timeout_s)
        for task in late:
            task.cancel()
        await asyncio.gather(*late, return_exceptions=True)


class RoutineDispatcher:
    """Own a bounded batch of running and queued fires across ticks."""

    def __init__(
        self, max_concurrent_fires: int, *, clock: Callable[[], datetime] | None = None
    ) -> None:
        if max_concurrent_fires < 1:
            raise ValueError("max_concurrent_fires must be positive")
        self.clock = clock or (lambda: datetime.now(UTC))
        self.max_concurrent_fires = max_concurrent_fires
        self.semaphore = asyncio.Semaphore(max_concurrent_fires)
        self._tasks: dict[uuid.UUID, asyncio.Task[None]] = {}
        self._versions: dict[uuid.UUID, datetime] = {}
        self._starting: dict[uuid.UUID, bool] = {}
        self.closing = False

    @property
    def in_flight_ids(self) -> frozenset[uuid.UUID]:
        return frozenset(key for key, task in self._tasks.items() if not task.done())

    @property
    def in_flight_versions(self) -> dict[uuid.UUID, datetime]:
        return {key: self._versions[key] for key in self.in_flight_ids}

    @property
    def available(self) -> int:
        # Preserve the predecessor's 20-row claim batch even when some fires
        # must wait for the semaphore. Already-eligible slots must not age out
        # merely because the concurrency limit is smaller than the batch.
        return max(0, max(20, self.max_concurrent_fires) - len(self.in_flight_ids))

    def start_claim(self, row: RoutineRow, work: Coroutine[object, object, None]) -> None:
        self._starting[row.id] = False
        self.start(row.id, work, updated_at=row.updated_at)

    def start(
        self, routine_id: uuid.UUID, work: Coroutine[object, object, None], *, updated_at: datetime
    ) -> None:
        task = asyncio.create_task(work)
        self._tasks[routine_id] = task
        self._versions[routine_id] = updated_at

        def finished(done: asyncio.Task[None]) -> None:
            if self._tasks.get(routine_id) is done:
                del self._tasks[routine_id]
                del self._versions[routine_id]
                self._starting.pop(routine_id, None)

        task.add_done_callback(finished)

    def take_shutdown_request(self, routine_id: uuid.UUID) -> bool:
        """A task cancelled before its first step cannot run its own finally block."""
        return self._starting.pop(routine_id)

    async def drain(self) -> None:
        """Wait for already-dispatched work (one-shot execution)."""
        tasks = list(self._tasks.values())
        if tasks:
            try:
                await asyncio.wait(tasks)
            except asyncio.CancelledError:
                await self.close()
                raise
            await asyncio.gather(*tasks)

    def begin_shutdown(self) -> None:
        """Stop starting fires and request cancellation once."""
        if self.closing:
            return
        self.closing = True
        for routine_id, task in self._tasks.items():
            if routine_id in self._starting:
                self._starting[routine_id] = True
            else:
                task.cancel()

    async def close(self) -> None:
        """Cancel and join fires before releasing database/client resources."""
        self.begin_shutdown()
        tasks = list(self._tasks.values())
        if tasks:
            await _join_cleanup(asyncio.gather(*tasks, return_exceptions=True))


async def _join_cleanup[T](future: asyncio.Future[T]) -> T:
    """Wait for one cleanup through repeated cancellation, then propagate it."""
    cancelled: asyncio.CancelledError | None = None
    while not future.done():
        try:
            await asyncio.wait((future,))
        except asyncio.CancelledError as error:
            cancelled = error
    result = future.result()
    if cancelled is not None:
        raise cancelled
    return result


async def record_refusal(
    s: AsyncSession,
    sm: async_sessionmaker[AsyncSession],
    row: RoutineRow,
    reason: str,
    *,
    error: str | None = None,
    fault: bool = False,
    notify_owner: OwnerNotifier | None,
    expected_destination: tuple[str | None, str | None] | None = None,
    expected_private: RoutineRow | None = None,
    expected_row: RoutineRow | None = None,
) -> None:
    """Record a fire refused before it ran, on `s`, as an issue; tell the owner once `s` commits.

    `reason` is a fixed word; `error` the text the routine panel shows, else `reason`. A
    `fault` (Daimon's, not the owner's) is logged as `routine.fire_failed`, which alerting
    counts; a refusal the owner can fix logs `routine.fire_refused` at info. Both record
    a `routine.fire_failed` issue, a refusal at warning. `notify_owner` None tells nobody.
    """
    await record_result(
        s,
        row.id,
        tail=None,
        error=error or reason,
        expected_destination=expected_destination,
        expected_private=expected_private,
        expected_row=expected_row,
    )
    (log.warning if fault else log.info)(
        "routine.fire_failed" if fault else "routine.fire_refused",
        tenant_id=str(row.tenant_id),
        routine_id=str(row.id),
        agent_id=row.agent_id,
        reason=reason,
    )
    report_ops_event(
        sm,
        OpsEvent(
            "routine.fire_failed",
            row.tenant_id,
            reason=reason,
            severity=None if fault else "warning",
            routine_id=row.id,
            agent_id=row.agent_id,
        ),
        logged=False,
    )

    # After the commit, so a rolled-back refusal tells nobody and its retry tells once.
    def told_after_commit(_: Session) -> None:
        tell_owner(notify_owner, row, reason, channel_told=False)

    event.listen(s.sync_session, "after_commit", told_after_commit, once=True)


class RoutineFireStore:
    """`FireStore` over a claimed routine row: every write fenced on the row as claimed."""

    def __init__(
        self,
        sm: async_sessionmaker[AsyncSession],
        row: RoutineRow,
        notify_owner: OwnerNotifier | None = None,
        *,
        record: Callable[..., Awaitable[bool]] = record_result,
        heal: Callable[..., Awaitable[bool]] = update_routine_agent_id,
    ) -> None:
        self._sm, self._row, self._notify = sm, row, notify_owner
        self.fence_skip = False
        self._record, self._heal = record, heal

    def execution(self, lifetime_s: float) -> AbstractAsyncContextManager[None]:
        return self._execution(lifetime_s)

    @asynccontextmanager
    async def _execution(self, lifetime_s: float) -> AsyncIterator[None]:
        """The fire's grant, holding the routine's revision as claimed: its tool calls are
        placed and approved only while the routine still has it."""
        async with routine_execution(
            self._sm,
            self._row.tenant_id,
            self._row.id,
            lifetime_s=lifetime_s,
            revision=await self._claimed_revision(),
        ):
            yield

    async def _claimed_revision(self) -> str | None:
        """The claimed row's revision, read within `REVISION_READ_S`. It only adds what a
        fire's tool calls may do, so a read that fails or is slow fires as before with none:
        that fire is then placed nowhere and uses no approval."""
        from daimon.core.routine_approval import revision_now

        async def read() -> str:
            async with self._sm() as session:
                return await revision_now(session, self._row)

        try:
            return await asyncio.wait_for(read(), timeout=REVISION_READ_S)
        except Exception:
            log.warning(
                "routine.revision_unread",
                tenant_id=str(self._row.tenant_id),
                routine_id=str(self._row.id),
                exc_info=True,
            )
            return None

    def execution_id(self) -> uuid.UUID | None:
        """The turn store is constructed inside the dispatcher's execution binding."""
        execution = current_intake_execution.get()
        if (
            execution is None
            or isinstance(execution, WorkflowExecution)
            or execution[0] != self._row.id
        ):
            return None
        return execution[1]

    async def retire(self, session: AsyncSession) -> None:
        identity = self.execution_id()
        if identity is None:
            return
        try:
            await retire_routine_execution(session, self._row.tenant_id, self._row.id, identity)
        except (Exception, asyncio.CancelledError) as error:
            log.warning(
                "scheduler.execution_grant_revoke_failed",
                tenant_id=str(self._row.tenant_id),
                routine_id=str(self._row.id),
                error_class=type(error).__name__,
            )
            raise

    async def refuse(
        self,
        session: AsyncSession,
        reason: str,
        *,
        error: str | None = None,
        fault: bool = False,
        tell: bool = True,
        fence: Fence = "claim",
    ) -> None:
        row = self._row
        destination = (row.destination_kind, row.destination_id)
        current = True
        if row.last_fired_at is not None:
            current = await lock_unfinished_claim(session, row)
        if current is not None:
            await record_refusal(
                session,
                self._sm,
                row,
                reason,
                error=error,
                fault=fault,
                notify_owner=self._notify if tell and current else None,
                expected_destination=None if fence == "private" else destination,
                expected_private=row if row.destination_kind == "dm" or fence != "claim" else None,
                expected_row=row if fence == "claim" else None,
            )
        await self.retire(session)

    async def fail(
        self, session: AsyncSession, *, error: str, reason: TerminationReason | None
    ) -> bool | None:
        if (
            isinstance(self, _ClaimedFire)
            and reason is TerminationReason.INTERRUPTED
            and error == INTERRUPTED_ERROR
        ):
            matched = await recover_interrupted_completion(
                session, self._row, finished_at=datetime.now(UTC)
            )
            self.fence_skip = matched is not True
            await self.retire(session)
            return None if matched is None else False
        if self._row.last_fired_at is not None:
            current = await lock_unfinished_claim(session, self._row)
            self.fence_skip = current is not True
            if current is None:
                await self.retire(session)
                return None
        told = await record_routine_failure(session, self._row, error=error, reason=reason)
        await self.retire(session)
        return told

    def tell_owner(self, reason: str | None, *, channel_told: bool | None) -> None:
        if channel_told is not None and not self.fence_skip:
            tell_owner(self._notify, self._row, reason, channel_told=channel_told)

    async def pause_for_lapsed_role(self, session: AsyncSession, *, error: str) -> bool:
        paused = await pause_for_lapsed_role(session, self._row, error=error)
        await self.retire(session)
        return paused

    async def lapsed_role_card(self) -> tuple[str, str]:
        return lapsed_role_card(self._row, await routine_agent_name(self._sm, self._row))

    async def heal_agent_id(self, agent_id: str) -> bool:
        row = self._row
        async with self._sm() as s, s.begin():
            healed = await self._heal(s, row.id, agent_id, expected_updated_at=row.updated_at)
        if healed:
            self._row = row.model_copy(update={"agent_id": agent_id})
        return healed

    async def sandbox(self, settings: Settings, *, platform: str) -> RoutineSandbox | None:
        return await routine_sandbox(self._sm, settings, self._row, platform=platform)

    async def finish(self, result: FireResult) -> None:
        """Record the result; a run that reported a problem tells its owner once per streak,
        when the write that records it starts one (`record_result`): never for a result an
        edit rejected, nor twice for one streak. Daimon posts nothing about the problem in
        the room: the result goes as it would."""
        row = self._row
        destination = (row.destination_kind, row.destination_id)
        clock = _completion_clock.get()
        completion = {"finished_at": clock()} if clock is not None else {}
        async with self._sm() as s, s.begin():
            if row.destination_kind is None:
                first_problem = await self._record(
                    s,
                    row.id,
                    tail=result.tail,
                    error=None,
                    problem=result.problem,
                    expected_row=row,
                    **completion,
                )
            elif row.destination_kind == "dm":
                first_problem = await self._record(
                    s,
                    row.id,
                    tail=result.tail,
                    delivery_payload=result.payload,
                    error=None,
                    problem=result.problem,
                    delivery="pending",
                    producing_agent_id=result.producing_agent_id,
                    expected_destination=destination,
                    expected_private=row,
                    expected_row=row,
                    **completion,
                )
            else:
                first_problem = await self._record(
                    s,
                    row.id,
                    tail=result.tail,
                    delivery_payload=result.payload,
                    delivery_hold=result.hold,
                    error=None,
                    problem=result.problem,
                    delivery=result.delivery,
                    delivery_note=result.note,
                    expected_destination=destination,
                    expected_row=row,
                    **completion,
                )
            await self.retire(s)
        if result.problem is not None and first_problem:
            self.tell_owner(problem_reason(result.problem), channel_told=False)


async def _record_fire_error(
    sm: async_sessionmaker[AsyncSession],
    row: RoutineRow,
    msg: str,
    reason: TerminationReason | None,
    *,
    error_class: str | None = None,
    notify_owner: OwnerNotifier | None = None,
) -> bool | None:
    """Return whether the failure was confirmed, uncertain or superseded."""
    store = RoutineFireStore(sm, row, notify_owner)
    return await record_fire_error(
        sm, routine_subject(row), store, msg, reason, error_class=error_class
    )


class _ClaimedFire(RoutineFireStore):
    """The dispatcher owns this exact execution, including an uncertain INSERT."""

    _identity: uuid.UUID | None = None

    def execution_id(self) -> uuid.UUID | None:
        return self._identity

    @asynccontextmanager
    async def _execution(self, lifetime_s: float) -> AsyncIterator[None]:
        revision = await self._claimed_revision()
        self._identity = uuid.uuid4()
        async with bind_routine_execution(
            self._sm,
            self._row.tenant_id,
            self._row.id,
            self._identity,
            lifetime_s=lifetime_s,
            revision=revision,
        ):
            yield

    async def retire_alone(self) -> None:
        """A routine lock must not prevent a separate grant deletion."""
        if self._identity is None:
            return
        try:
            async with asyncio.timeout(1), self._sm() as session, session.begin():
                await retire_routine_execution(
                    session, self._row.tenant_id, self._row.id, self._identity
                )
        except (Exception, asyncio.CancelledError) as error:
            log.warning(
                "scheduler.execution_grant_retirement_unconfirmed",
                tenant_id=str(self._row.tenant_id),
                routine_id=str(self._row.id),
                error_class=type(error).__name__,
            )
            if isinstance(error, asyncio.CancelledError):
                raise


async def _release_slot(
    sm: async_sessionmaker[AsyncSession],
    row: RoutineRow,
    store: _ClaimedFire,
    status: FireStatus,
) -> bool:
    """Return the slot and retire its execution in the same transaction."""
    try:
        async with asyncio.timeout(SLOT_RELEASE_TIMEOUT_S), sm() as s, s.begin():
            if status == "unstarted":
                returned = await release_unstarted_slot(s, row)
            else:
                returned = not store.fence_skip and await release_claimed_slot(s, row)
            if not returned:
                await complete_claim(s, row)
            await store.retire(s)
    except Exception as error:
        log.warning(
            "release_claimed_slot failed",
            routine_id=str(row.id),
            error_class=type(error).__name__,
        )
        return False
    return True


async def _record_cut_unless_given_back(
    sm: async_sessionmaker[AsyncSession],
    row: RoutineRow,
    notify_owner: OwnerNotifier | None,
    store: _ClaimedFire,
) -> bool:
    """Reconcile an uncertain return without replacing a finish or an actual return."""
    try:
        async with asyncio.timeout(CUT_RECORD_TIMEOUT_S), sm() as s, s.begin():
            recorded = await record_cut_unless_given_back(s, row)
            await store.retire(s)
    except Exception as error:
        log.warning(
            "record_cut_unless_given_back failed",
            routine_id=str(row.id),
            error_class=type(error).__name__,
        )
        return False
    if recorded:
        report_failure(
            sm,
            row.tenant_id,
            TerminationReason.INTERRUPTED.value,
            agent_id=row.agent_id,
            routine_id=row.id,
        )
        tell_owner(notify_owner, row, TerminationReason.INTERRUPTED, channel_told=False)
    return True


async def run_one_tick(
    *,
    now: datetime,
    sm: async_sessionmaker[AsyncSession],
    fire: FireFn,
    max_age: timedelta,
    max_concurrent_fires: int,
    dispatch_timeout_s: float,
    dispatcher: RoutineDispatcher | None = None,
    wait_for_completion: bool = False,
    notify_owner: OwnerNotifier | None = None,
) -> RoutineDispatcher:
    """Claim and dispatch a tick without awaiting routine completion.

    Reuse the returned dispatcher across ticks and close it on shutdown.
    Set wait_for_completion=True for a one-shot batch. Active routines are
    excluded and their intervening slots are recorded as skipped.
    Retain a bounded claimed batch, including work waiting for the semaphore.
    `notify_owner` tells the owner of a run that failed (`tell_owner`).
    """
    one_shot = wait_for_completion
    loop = asyncio.get_running_loop()
    tick_started = loop.time()
    dispatcher = dispatcher or RoutineDispatcher(
        max_concurrent_fires, clock=lambda: now + timedelta(seconds=loop.time() - tick_started)
    )
    if dispatcher.closing:
        return dispatcher
    active_versions = dispatcher.in_flight_versions
    active_ids = frozenset(active_versions)

    async def return_pending(row: RoutineRow) -> None:
        store = _ClaimedFire(sm, row, notify_owner)
        if not await _release_slot(sm, row, store, "unstarted"):
            await _record_cut_unless_given_back(sm, row, notify_owner, store)

    rows: list[RoutineRow] = []
    try:
        async with sm() as session, session.begin():
            try:
                await advance_stale(
                    session, now=now, max_age=max_age, in_flight_versions=active_versions
                )
            except Exception:
                log.exception("advance_stale failed")
            try:
                rows = await claim_due_fireable(
                    session,
                    now=now,
                    max_age=max_age,
                    limit=min(20, dispatcher.available),
                    exclude_ids=active_ids,
                )
            except Exception:
                log.exception("claim_due_fireable failed")
                return dispatcher

        try:
            async with sm() as intake_session:
                intake_bindings = await configured_routines(
                    intake_session, {row.tenant_id for row in rows}
                )
        except Exception:
            log.exception("configured_routines failed")
            for row in rows:
                recorded = await _record_fire_error(
                    sm, row, "routine_configuration_check_failed", None
                )
                if recorded is False:
                    # No fire was dispatched and no grant was issued. Finish the
                    # claim without replaying the failure or advancing its schedule.
                    try:
                        async with asyncio.timeout(1), sm() as recovery, recovery.begin():
                            await complete_claim(recovery, row, finished_at=dispatcher.clock())
                    except Exception as error:
                        log.warning(
                            "scheduler.failure_completion_unconfirmed",
                            tenant_id=str(row.tenant_id),
                            routine_id=str(row.id),
                            error_class=type(error).__name__,
                        )
            return dispatcher
    except (Exception, asyncio.CancelledError):
        if rows:
            await _join_cleanup(asyncio.gather(*(return_pending(row) for row in rows)))
        raise

    if dispatcher.closing:
        await _join_cleanup(asyncio.gather(*(return_pending(row) for row in rows)))
        return dispatcher

    fireable: list[RoutineRow] = list(rows)

    # A persistent semaphore bounds fires across every tick.
    sem = dispatcher.semaphore
    clock = dispatcher.clock

    async def _fire_guarded(row: RoutineRow) -> None:
        # Per-fire correlation context: every log line emitted inside this
        # fire — claim/advance/record-result and the turn body — carries a fresh
        # rid and the row's tenant_id. Unbind in finally so the context is clean
        # even on the error paths.
        rid = generate_request_id()
        structlog.contextvars.bind_contextvars(rid=rid, tenant_id=str(row.tenant_id))

        store = _ClaimedFire(sm, row, notify_owner)

        async def turn() -> None:
            token = _completion_clock.set(clock)
            try:
                await fire(row)
            finally:
                _completion_clock.reset(token)

        async def settle(status: FireStatus, unconfirmed: UnconfirmedWrite) -> None:
            recovered = False
            retired = False
            repair = unconfirmed is TerminationReason.INTERRUPTED
            fenced = unconfirmed is not None or store.fence_skip or status in SLOT_GIVEN_BACK
            try:
                async with asyncio.timeout(1), sm() as session, session.begin():
                    finished_at = clock()
                    if repair:
                        recovered = await recover_interrupted_completion(
                            session, row, finished_at=finished_at
                        )
                    elif unconfirmed == "failure":
                        # The first transaction may have committed, rolled back or
                        # expired before checkout. Only this open claim can match.
                        await complete_claim(session, row, finished_at=finished_at)
                    await store.retire(session)
                    await skip_slots_during_fire(
                        session,
                        routine_id=row.id,
                        finished_at=finished_at,
                        expected_updated_at=row.updated_at,
                        expected_claim=row if fenced else None,
                    )
            except Exception as exc:
                if repair:
                    log.warning(
                        "scheduler.interrupted_completion_unconfirmed",
                        tenant_id=str(row.tenant_id),
                        routine_id=str(row.id),
                        last_fired_at=(
                            row.last_fired_at.isoformat() if row.last_fired_at else None
                        ),
                        last_fired_slot=(
                            row.last_fired_slot.isoformat() if row.last_fired_slot else None
                        ),
                        error_class=type(exc).__name__,
                    )
                elif unconfirmed == "failure":
                    log.warning(
                        "scheduler.failure_completion_unconfirmed",
                        tenant_id=str(row.tenant_id),
                        routine_id=str(row.id),
                        error_class=type(exc).__name__,
                    )
                else:
                    log.warning(
                        "scheduler.completion_skip_failed",
                        routine_id=str(row.id),
                        error_class=type(exc).__name__,
                    )
            else:
                retired = True
                if recovered:
                    tell_owner(notify_owner, row, TerminationReason.INTERRUPTED, channel_told=False)
            finally:
                try:
                    if status in SLOT_GIVEN_BACK and await _release_slot(sm, row, store, status):
                        retired = True
                    elif status == "unstarted":
                        confirmed = await _record_cut_unless_given_back(
                            sm, row, notify_owner, store
                        )
                        retired = retired or confirmed
                    elif status == "unreadable":
                        # A lost answer may have returned the slot already.
                        # The conditional return preserves that outcome.
                        confirmed = await _release_slot(sm, row, store, status)
                        retired = retired or confirmed
                finally:
                    if not retired:
                        await store.retire_alone()

        async def join_settlement(status: FireStatus, unconfirmed: UnconfirmedWrite) -> None:
            task = asyncio.create_task(settle(status, unconfirmed), name="routine.settlement")
            await _join_cleanup(task)

        try:
            if dispatcher.take_shutdown_request(row.id):
                await join_settlement("unstarted", None)
                raise asyncio.CancelledError
            await fire_guarded(
                routine_subject(row),
                store,
                turn,
                Dispatch(sm, sem, dispatch_timeout_s, capture=capture_exception_with_scope),
                intake_bound=(row.tenant_id, row.id) in intake_bindings,
                settle=join_settlement,
            )
        finally:
            structlog.contextvars.unbind_contextvars("rid", "tenant_id")

    # Pitfall 2: spawn each fire as its own task so asyncio.create_task copies the
    # current contextvars context at creation — concurrent fires then bind into
    # ISOLATED contexts and never cross-contaminate rids. Bare coroutines in gather
    # would share one context (the semaphore alone does NOT fix this).
    for row in fireable:
        dispatcher.start_claim(row, _fire_guarded(row))
    if one_shot:
        await dispatcher.drain()

    log.info(
        "scheduler.tick",
        claimed=len(rows),
        fired=len(fireable),
    )
    return dispatcher
