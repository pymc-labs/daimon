"""A fire that failed or did not run: its log line, ops event, record and owner notice.

`report_failure` is the log line and ops event of every unattended run, a routine's fire
or a live workflow run, keyed by its routine or its workflow."""

from __future__ import annotations

import asyncio
import uuid

import structlog
from daimon.core.fire.store import FireGuardStore
from daimon.core.fire.subject import Subject
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.turn.termination import TerminationReason
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

FIRE_ERROR_WRITE_TIMEOUT_S = 1.0

# Fires that did not run on purpose, or that a shutdown stopped before their agent received
# anything (their slot goes back): logged as `routine.fire_skipped` (info), never as a failure.
BENIGN_FIRE_REASONS = frozenset(
    {"routines_turned_off", "lead_intake_turned_off", "scheduler_shutdown"}
)


async def record_fire_error(
    sm: async_sessionmaker[AsyncSession],
    subject: Subject,
    store: FireGuardStore,
    msg: str,
    reason: TerminationReason | None,
    *,
    error_class: str | None = None,
) -> bool | None:
    """Return True for a confirmed write, False for uncertainty and None for a winner."""
    fixed = reason.value if reason is not None else msg

    def report() -> None:
        report_failure(
            sm,
            subject.tenant_id,
            fixed,
            error_class=error_class,
            agent_id=subject.agent_id,
            routine_id=subject.id,
        )

    try:
        async with asyncio.timeout(FIRE_ERROR_WRITE_TIMEOUT_S), sm() as s, s.begin():
            told = await store.fail(s, error=msg, reason=reason)
    except asyncio.CancelledError:
        report()
        raise
    except Exception as error:
        report()
        log.warning(
            "record_result(error) failed",
            routine_id=str(subject.id),
            error_class=type(error).__name__,
        )
        return False
    if told is None:
        return None
    report()
    store.tell_owner(reason, channel_told=told)
    return True


def report_failure(
    sm: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    reason: str,
    *,
    error_class: str | None = None,
    agent_id: str | None = None,
    routine_id: uuid.UUID | None = None,
    workflow_id: uuid.UUID | None = None,
    workflow_run_id: uuid.UUID | None = None,
) -> None:
    """Log an unattended run that failed or did not run and, unless that was on purpose,
    raise its ops event. `reason` is a fixed word, never exception text."""
    benign = reason in BENIGN_FIRE_REASONS
    event = "routine.fire_skipped" if benign else "routine.fire_failed"
    ids = {"routine_id": routine_id, "workflow_id": workflow_id, "workflow_run_id": workflow_run_id}
    (log.info if benign else log.warning)(
        event,
        tenant_id=str(tenant_id),
        **{k: str(v) for k, v in ids.items() if v is not None},
        agent_id=agent_id,
        reason=reason,
        error_class=error_class,
    )
    if not benign:
        report_ops_event(
            sm,
            OpsEvent(
                "routine.fire_failed",
                tenant_id,
                reason=error_class or reason,
                routine_id=routine_id,
                agent_id=agent_id,
                workflow_id=workflow_id,
                workflow_run_id=workflow_run_id,
            ),
            logged=False,
        )
