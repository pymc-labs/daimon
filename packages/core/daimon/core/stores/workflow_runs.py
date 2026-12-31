"""Store for workflow runs, their steps, attempts and waits, as the engine loops use them.

Lock order is always run row, then step rows, so a settle (which locks the run to append
to its ledger) and a claim never wait on each other in a cycle. A claim takes both with
SKIP LOCKED, bumps the step's `generation` and leases it to one worker; a settle names
the generation it ran under and is refused when the step moved on (cancelled, redriven,
reclaimed) meanwhile.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any, Final, Literal, TypedDict, Unpack
from typing import cast as typed

from daimon.core._models import (
    Tenant,
    Workflow,
    WorkflowAttempt,
    WorkflowGrant,
    WorkflowLane,
    WorkflowRun,
    WorkflowStep,
    WorkflowStepActivity,
    WorkflowVersion,
    WorkflowWait,
)
from daimon.core.stores.file_uploads import delete_run_uploads
from daimon.core.stores.tenants import live_tenant_ids
from daimon.core.workflows.engine import ACTIVE, ErrorClass, StepStatus
from pydantic import BaseModel, ConfigDict
from sqlalchemy import (
    ColumnElement,
    CursorResult,
    Text,
    and_,
    case,
    cast,
    delete,
    func,
    literal,
    or_,
    select,
    true,
    update,
)
from sqlalchemy.dialects.postgresql import JSONB, insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

ACTIVE_RUN_STATES = ("queued", "running", "waiting")
ACTIVITY_LIMIT = 200
#: Tool calls are what a run is checked by, so far more of them are kept.
CALL_LIMIT = 2000
#: How deep workflows call (and chain) others; a called run's cost reaches each caller.
MAX_CHAIN_DEPTH = 3
AttemptStatus = Literal["running", "succeeded", "failed", "abandoned"]
CallOutcome = Literal["done", "failed", "refused", "waiting"]
#: How a tool call was approved: by publishing the workflow, or by an answer while it ran.
ApprovedHow = Literal["publish", "once", "always"]


class _Row(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)


class ActivityRow(_Row):
    at: datetime
    kind: str
    text: str
    tool: str | None
    arguments: str | None
    outcome: CallOutcome | None
    approved_by_account_id: uuid.UUID | None
    approved_how: ApprovedHow | None


class RunRow(_Row):
    id: uuid.UUID
    tenant_id: uuid.UUID
    workflow_id: uuid.UUID
    version: int
    number: int
    mode: Literal["live", "test"]
    status: str
    waiting_reason: str | None
    outcome: str | None
    failure_reason: str | None
    failure_message: str | None
    failure_step: str | None
    run_as_account_id: uuid.UUID | None
    triggered_by: dict[str, Any]
    trigger_kind: str
    trigger_key: str
    inputs: dict[str, Any]
    untrusted_inputs: bool
    label: str | None
    concurrency_key: str | None
    parent_run_id: uuid.UUID | None
    #: The Workflow step (or For each item) this child run reports back to.
    parent_step_id: uuid.UUID | None
    forked_from_run_id: uuid.UUID | None
    forked_from_step: str | None
    redrive_count: int
    test_options: dict[str, Any] | None
    origin: dict[str, Any] | None
    card: dict[str, Any] | None
    budget_usd: Decimal
    cost_usd: Decimal
    #: The requests in `cost_usd` still billed at an estimate.
    estimates: int = 0
    deadline_at: datetime | None
    last_seq: int
    head_hash: str | None
    started_at: datetime | None
    ended_at: datetime | None
    created_at: datetime

    @property
    def started_by(self) -> uuid.UUID | None:
        """The person who started it, when one did."""
        raw = self.triggered_by.get("account_id")
        try:
            return uuid.UUID(raw) if isinstance(raw, str) else None
        except ValueError:
            return None


class StepRow(_Row):
    id: uuid.UUID
    tenant_id: uuid.UUID
    run_id: uuid.UUID
    node_id: str
    visit: int
    #: A For each item: its index, its For each step, and `{"item": ..., "index": ...}`.
    item_index: int | None
    parent_step_id: uuid.UUID | None
    inputs: Any
    status: StepStatus
    waiting_reason: str | None
    output: Any
    files: list[Any] = []
    posted: list[str] = []
    summary: str | None
    route: str | None
    error_class: ErrorClass | None
    error_message: str | None
    via: list[str]
    reused: Literal["fork", "pinned"] | None
    lane: str | None
    lease_owner: str | None
    lease_expires_at: datetime | None
    generation: int
    cost_usd: Decimal
    ready_at: datetime | None
    started_at: datetime | None
    ended_at: datetime | None


class AttemptRow(_Row):
    id: uuid.UUID
    step_id: uuid.UUID
    number: int
    status: AttemptStatus
    error_class: str | None
    session_id: str | None
    send_intent_at: datetime | None
    started_at: datetime
    ended_at: datetime | None


class WaitRow(_Row):
    id: uuid.UUID
    tenant_id: uuid.UUID
    run_id: uuid.UUID
    step_id: uuid.UUID
    kind: str
    status: str
    expires_at: datetime | None
    remind_at: datetime | None
    next_check_at: datetime | None
    shown: dict[str, Any] | None
    opened_at: datetime


class StepWrite(TypedDict, total=False):
    """A step's new state, keyed by `(node_id, visit)` in `save_steps`."""

    status: str
    waiting_reason: str | None
    output: Any
    files: list[Any]
    posted: list[str]
    summary: str | None
    route: str | None
    error_class: str | None
    error_message: str | None
    via: list[str]
    reused: str | None
    #: Only set when the step is first written; `set_lane` refines it.
    lane: str | None
    lease_owner: str | None
    lease_expires_at: datetime | None
    ready_at: datetime | None
    started_at: datetime | None
    ended_at: datetime | None


class RunChanges(TypedDict, total=False):
    status: str
    waiting_reason: str | None
    outcome: str | None
    failure_reason: str | None
    failure_message: str | None
    failure_step: str | None
    budget_usd: Decimal
    deadline_at: datetime | None
    redrive_count: int
    started_at: datetime | None
    ended_at: datetime | None
    card: dict[str, Any] | None


async def create_run(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    version: int,
    mode: Literal["live", "test"],
    run_as_account_id: uuid.UUID | None,
    triggered_by: dict[str, Any],
    trigger_kind: str,
    trigger_key: str,
    inputs: dict[str, Any],
    budget_usd: Decimal,
    deadline_at: datetime | None,
    untrusted_inputs: bool = False,
    label: str | None = None,
    concurrency_key: str | None = None,
    parent_run_id: uuid.UUID | None = None,
    parent_step_id: uuid.UUID | None = None,
    forked_from_run_id: uuid.UUID | None = None,
    forked_from_step: str | None = None,
    test_options: dict[str, Any] | None = None,
    origin: dict[str, Any] | None = None,
) -> RunRow:
    """A queued run, numbered from the workflow's counter. Only `runs.start_run` calls this."""
    number = await session.scalar(
        update(Workflow)
        .where(Workflow.id == workflow_id, Workflow.tenant_id == tenant_id)
        .values(run_counter=Workflow.run_counter + 1)
        .returning(Workflow.run_counter)
    )
    if number is None:
        raise LookupError(f"No workflow {workflow_id}")
    orm = WorkflowRun(
        tenant_id=tenant_id,
        workflow_id=workflow_id,
        version=version,
        number=number,
        mode=mode,
        run_as_account_id=run_as_account_id,
        triggered_by=triggered_by,
        trigger_kind=trigger_kind,
        trigger_key=trigger_key,
        inputs=inputs,
        untrusted_inputs=untrusted_inputs,
        label=label,
        concurrency_key=concurrency_key,
        parent_run_id=parent_run_id,
        parent_step_id=parent_step_id,
        forked_from_run_id=forked_from_run_id,
        forked_from_step=forked_from_step,
        test_options=test_options,
        origin=origin,
        budget_usd=budget_usd,
        deadline_at=deadline_at,
    )
    session.add(orm)
    await session.flush()
    await session.refresh(orm)
    return RunRow.model_validate(orm)


async def tenant_of(session: AsyncSession, run_id: uuid.UUID) -> uuid.UUID | None:
    """A run's workspace, for a press in a private message that names none."""
    return await session.scalar(select(WorkflowRun.tenant_id).where(WorkflowRun.id == run_id))


async def get_run(
    session: AsyncSession,
    run_id: uuid.UUID,
    *,
    tenant_id: uuid.UUID | None = None,
    lock: bool = False,
    skip_locked: bool = False,
) -> RunRow | None:
    """The run; `lock` holds its row (the ledger's seq lock), `skip_locked` gives up at once."""
    stmt = select(WorkflowRun).where(WorkflowRun.id == run_id)
    if tenant_id is not None:
        stmt = stmt.where(WorkflowRun.tenant_id == tenant_id)
    if lock:
        stmt = stmt.with_for_update(skip_locked=skip_locked)
    orm = (
        await session.execute(stmt.execution_options(populate_existing=True))
    ).scalar_one_or_none()
    return None if orm is None else RunRow.model_validate(orm)


async def run_of_event(session: AsyncSession, event_id: uuid.UUID) -> uuid.UUID | None:
    """The run a trigger event already started, if any."""
    stmt = select(WorkflowRun.id).where(
        WorkflowRun.triggered_by.has_key("event_id"),
        WorkflowRun.triggered_by["event_id"].astext == str(event_id),
    )
    return await session.scalar(stmt.limit(1))


async def carded_runs(
    session: AsyncSession, *, platform: str, ended_after: datetime, started_after: datetime
) -> list[RunRow]:
    """Runs started from a chat card on `platform` that are going or ended after `ended_after`."""
    card = WorkflowRun.triggered_by["card"]
    stmt = select(WorkflowRun).where(
        card["platform"].astext == platform,
        WorkflowRun.created_at >= started_after,
        (WorkflowRun.ended_at.is_(None)) | (WorkflowRun.ended_at >= ended_after),
    )
    return [RunRow.model_validate(orm) for orm in (await session.execute(stmt)).scalars()]


async def show_on_card(session: AsyncSession, run_id: uuid.UUID, card: Mapping[str, str]) -> None:
    """Name the chat message that shows the run, for the run card follower."""
    orm = await session.get(WorkflowRun, run_id, with_for_update=True)
    if orm is not None:
        orm.triggered_by = {**orm.triggered_by, "card": dict(card)}


async def update_run(
    session: AsyncSession, run_id: uuid.UUID, **changes: Unpack[RunChanges]
) -> None:
    await session.execute(update(WorkflowRun).where(WorkflowRun.id == run_id).values(**changes))


async def add_cost(
    session: AsyncSession,
    *,
    run_id: uuid.UUID,
    step_id: uuid.UUID | None,
    cost_usd: Decimal,
    attempt_id: uuid.UUID | None = None,
    estimates: int = 0,
) -> None:
    """Roll a debit up to the run, and to its step and attempt when known; a called run's
    debit also reaches each calling run and its Workflow step, up to `MAX_CHAIN_DEPTH`.
    `estimates` changes the count of requests the run and attempt bill at an estimate."""
    if attempt_id is not None:
        await session.execute(
            update(WorkflowAttempt)
            .where(WorkflowAttempt.id == attempt_id)
            .values(
                cost_usd=WorkflowAttempt.cost_usd + cost_usd,
                estimates=WorkflowAttempt.estimates + estimates,
            )
        )
    at: uuid.UUID | None = run_id
    for _ in range(MAX_CHAIN_DEPTH + 1):
        if at is None:
            return
        if step_id is not None:
            await session.execute(
                update(WorkflowStep)
                .where(WorkflowStep.id == step_id)
                .values(cost_usd=WorkflowStep.cost_usd + cost_usd)
            )
        parent = (
            await session.execute(
                update(WorkflowRun)
                .where(WorkflowRun.id == at)
                .values(
                    cost_usd=WorkflowRun.cost_usd + cost_usd,
                    estimates=WorkflowRun.estimates + estimates,
                )
                .returning(WorkflowRun.parent_run_id, WorkflowRun.parent_step_id)
            )
        ).first()
        at, step_id = (parent[0], parent[1]) if parent else (None, None)


async def chain_budget(session: AsyncSession, run: RunRow) -> tuple[Decimal, Decimal]:
    """`(budget, spent)` of `run` or the calling run above it with the least left. Each debit
    reaches every caller (`add_cost`), so calls running at once share their caller's budget."""
    budget, spent = run.budget_usd, run.cost_usd
    at = run.parent_run_id
    for _ in range(MAX_CHAIN_DEPTH):
        row = (
            None
            if at is None
            else (
                await session.execute(
                    select(
                        WorkflowRun.budget_usd, WorkflowRun.cost_usd, WorkflowRun.parent_run_id
                    ).where(WorkflowRun.id == at)
                )
            ).one_or_none()
        )
        if row is None:
            break
        if row.budget_usd - row.cost_usd < budget - spent:
            budget, spent = row.budget_usd, row.cost_usd
        at = row.parent_run_id
    return budget, spent


async def attempt_of_session(
    session: AsyncSession, *, run_id: uuid.UUID, session_id: str, at: datetime
) -> tuple[uuid.UUID, uuid.UUID] | None:
    """`(step id, attempt id)` that `session_id` was working on at `at`, in `run_id`.

    A lane's session serves several steps in turn; the latest attempt that started on it
    by then is the one a model call belongs to.
    """
    row = (
        await session.execute(
            select(WorkflowAttempt.step_id, WorkflowAttempt.id)
            .join(WorkflowStep, WorkflowStep.id == WorkflowAttempt.step_id)
            .where(
                WorkflowStep.run_id == run_id,
                WorkflowAttempt.session_id == session_id,
                WorkflowAttempt.started_at <= at,
            )
            .order_by(WorkflowAttempt.started_at.desc())
            .limit(1)
        )
    ).first()
    return None if row is None else (row[0], row[1])


async def work_of_session(
    session: AsyncSession, *, tenant_id: uuid.UUID, session_id: str, at: datetime
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID] | None:
    """`(run id, step id, attempt id)` a provider lane's session was working on at `at`: what
    its usage, which carries no run, is stamped with (`attempt_of_session`'s rule)."""
    row = (
        await session.execute(
            select(WorkflowStep.run_id, WorkflowAttempt.step_id, WorkflowAttempt.id)
            .join(WorkflowStep, WorkflowStep.id == WorkflowAttempt.step_id)
            .join(WorkflowRun, WorkflowRun.id == WorkflowStep.run_id)
            .where(
                WorkflowRun.tenant_id == tenant_id,
                WorkflowAttempt.session_id == session_id,
                WorkflowAttempt.started_at <= at,
            )
            .order_by(WorkflowAttempt.started_at.desc())
            .limit(1)
        )
    ).first()
    return None if row is None else (row[0], row[1], row[2])


async def output_bytes(session: AsyncSession, run_id: uuid.UUID) -> int:
    """The size of every result the run's steps and items hold, as JSON text.

    A For each step's output only gathers its items', so it is not counted again.
    """
    item = aliased(WorkflowStep)
    total = await session.scalar(
        select(
            func.coalesce(func.sum(func.octet_length(cast(WorkflowStep.output, Text))), 0)
        ).where(
            WorkflowStep.run_id == run_id,
            ~select(item.id).where(item.parent_step_id == WorkflowStep.id).exists(),
        )
    )
    return int(total or 0)


async def list_steps(session: AsyncSession, run_id: uuid.UUID) -> list[StepRow]:
    """The run's node visits; For each items are `list_items`."""
    rows = await session.scalars(
        select(WorkflowStep)
        .where(WorkflowStep.run_id == run_id, WorkflowStep.item_index.is_(None))
        .order_by(WorkflowStep.created_at, WorkflowStep.node_id, WorkflowStep.visit)
        .execution_options(populate_existing=True)
    )
    return [StepRow.model_validate(orm) for orm in rows]


async def costly_running_steps(session: AsyncSession, *, limit: int) -> list[StepRow]:
    """Running steps that have spent something, for the per-step budget check."""
    rows = await session.scalars(
        select(WorkflowStep)
        .where(WorkflowStep.status == "running", WorkflowStep.cost_usd > 0)
        .order_by(WorkflowStep.cost_usd.desc())
        .limit(limit)
    )
    return [StepRow.model_validate(orm) for orm in rows]


async def list_items(
    session: AsyncSession, *, run_id: uuid.UUID, parent_step_id: uuid.UUID | None = None
) -> list[StepRow]:
    """For each items of one For each step, or of the whole run, in item order."""
    where = [WorkflowStep.run_id == run_id, WorkflowStep.item_index.is_not(None)]
    if parent_step_id is not None:
        where.append(WorkflowStep.parent_step_id == parent_step_id)
    rows = await session.scalars(
        select(WorkflowStep)
        .where(*where)
        .order_by(WorkflowStep.created_at, WorkflowStep.item_index)
        .execution_options(populate_existing=True)
    )
    return [StepRow.model_validate(orm) for orm in rows]


async def save_items(
    session: AsyncSession,
    *,
    parent: StepRow,
    items: Mapping[int, StepWrite],
    inputs: Mapping[int, Any] | None = None,
    bump_generation: bool = False,
) -> None:
    """Insert or update the items of a For each step by index; the caller holds the run lock."""
    for index, write in items.items():
        values: dict[str, Any] = dict(write)
        if inputs is not None and index in inputs:
            values["inputs"] = inputs[index]
        stmt = insert(WorkflowStep).values(
            tenant_id=parent.tenant_id,
            run_id=parent.run_id,
            node_id=parent.node_id,
            visit=parent.visit,
            item_index=index,
            parent_step_id=parent.id,
            **values,
        )
        changes = dict(values)
        if bump_generation:
            changes["generation"] = WorkflowStep.generation + 1
        await session.execute(
            stmt.on_conflict_do_update(constraint="uq_workflow_steps_visit", set_=changes)
        )


async def get_step(session: AsyncSession, step_id: uuid.UUID) -> StepRow | None:
    stmt = select(WorkflowStep).where(WorkflowStep.id == step_id)
    orm = (
        await session.execute(stmt.execution_options(populate_existing=True))
    ).scalar_one_or_none()
    return None if orm is None else StepRow.model_validate(orm)


async def save_steps(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    steps: Mapping[tuple[str, int], StepWrite],
    bump_generation: bool = False,
) -> None:
    """Insert or update steps by `(node_id, visit)`; the caller holds the run lock.

    `bump_generation` makes a running worker's settle stale (cancel, end of run).
    """
    for (node_id, visit), write in steps.items():
        stmt = insert(WorkflowStep).values(
            tenant_id=tenant_id, run_id=run_id, node_id=node_id, visit=visit, **write
        )
        changes: dict[str, Any] = dict(write)
        if "lane" in changes:
            changes["lane"] = func.coalesce(WorkflowStep.lane, stmt.excluded.lane)
        if bump_generation:
            changes["generation"] = WorkflowStep.generation + 1
        await session.execute(
            stmt.on_conflict_do_update(constraint="uq_workflow_steps_visit", set_=changes)
            if changes
            else stmt.on_conflict_do_nothing()
        )


async def cancel_active_steps(session: AsyncSession, *, run_id: uuid.UUID, now: datetime) -> None:
    """Every active step and item of the run cancelled, its worker's settle made stale."""
    await session.execute(
        update(WorkflowStep)
        .where(WorkflowStep.run_id == run_id, WorkflowStep.status.in_(ACTIVE))
        .values(
            status="cancelled",
            lease_owner=None,
            lease_expires_at=None,
            ended_at=now,
            generation=WorkflowStep.generation + 1,
        )
    )
    await session.execute(
        update(WorkflowAttempt)
        .where(
            WorkflowAttempt.status == "running",
            WorkflowAttempt.step_id.in_(
                select(WorkflowStep.id).where(WorkflowStep.run_id == run_id)
            ),
        )
        .values(status="abandoned", ended_at=now)
    )


async def ready_steps(
    session: AsyncSession,
    *,
    now: datetime,
    limit: int,
    full_tenants: Sequence[uuid.UUID] = (),
    full_owners: Sequence[uuid.UUID] = (),
) -> list[tuple[uuid.UUID, uuid.UUID, uuid.UUID | None, bool]]:
    """Due ready steps, oldest first: `(step id, tenant, run-as account, is an agent step)`.

    Agent steps of a workspace or run-as person at its cap are left out, so one busy
    workspace's backlog never fills the window the others' steps are read in."""
    owner = WorkflowRun.run_as_account_id
    room = and_(
        WorkflowStep.tenant_id.not_in(full_tenants),
        owner.is_(None) | owner.not_in(full_owners),
    )
    rows = await session.execute(
        select(
            WorkflowStep.id,
            WorkflowStep.tenant_id,
            WorkflowRun.run_as_account_id,
            WorkflowStep.lane.is_not(None),
        )
        .join(WorkflowRun, WorkflowRun.id == WorkflowStep.run_id)
        .where(
            WorkflowStep.status == "ready",
            WorkflowStep.ready_at <= now,
            WorkflowRun.status.in_(("running", "waiting")),
            WorkflowStep.tenant_id.in_(live_tenant_ids()),
            WorkflowStep.lane.is_(None) | room,
        )
        .order_by(WorkflowStep.ready_at)
        .limit(limit)
    )
    return [(a, b, c, d) for a, b, c, d in rows.tuples()]


async def running_counts(
    session: AsyncSession,
) -> tuple[int, dict[uuid.UUID, int], dict[uuid.UUID, int]]:
    """Running steps: in all, then agent steps (those with a lane) per tenant and per run-as
    account (the steps loop's caps)."""
    rows = await session.execute(
        select(
            WorkflowStep.tenant_id,
            WorkflowRun.run_as_account_id,
            func.count(),
            func.count().filter(WorkflowStep.lane.is_not(None)),
        )
        .join(WorkflowRun, WorkflowRun.id == WorkflowStep.run_id)
        .where(WorkflowStep.status == "running")
        .group_by(WorkflowStep.tenant_id, WorkflowRun.run_as_account_id)
    )
    total, tenants, owners = 0, dict[uuid.UUID, int](), dict[uuid.UUID, int]()
    for tenant_id, owner, count, agents in rows.tuples():
        total += count
        tenants[tenant_id] = tenants.get(tenant_id, 0) + agents
        if owner is not None:
            owners[owner] = owners.get(owner, 0) + agents
    return total, tenants, owners


async def claim_step(
    session: AsyncSession, *, step_id: uuid.UUID, owner: str, lease_until: datetime, now: datetime
) -> tuple[RunRow, StepRow, int] | None:
    """Lease a ready step: run row then step row, both SKIP LOCKED; None when taken.

    Returns the run, the leased step and the attempt's number: a new attempt, or the one
    still running when a reclaimed agent step is reattached to its session.
    """
    run_id = await session.scalar(select(WorkflowStep.run_id).where(WorkflowStep.id == step_id))
    if run_id is None:
        return None
    run = await get_run(session, run_id, lock=True, skip_locked=True)
    if run is None or run.status not in ("running", "waiting"):
        return None
    if await session.scalar(select(Tenant.archived_at).where(Tenant.id == run.tenant_id)):
        return None  # an archived workspace runs nothing; the step waits for it to return
    step = (
        await session.execute(
            select(WorkflowStep)
            .where(WorkflowStep.id == step_id, WorkflowStep.status == "ready")
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if step is None:
        return None
    kept = await session.scalar(
        select(WorkflowAttempt.number).where(
            WorkflowAttempt.step_id == step_id, WorkflowAttempt.status == "running"
        )
    )
    number = (
        kept
        or (
            await session.scalar(
                select(func.coalesce(func.max(WorkflowAttempt.number), 0)).where(
                    WorkflowAttempt.step_id == step_id
                )
            )
            or 0
        )
        + 1
    )
    await session.execute(
        update(WorkflowStep)
        .where(WorkflowStep.id == step_id)
        .values(
            status="running",
            lease_owner=owner,
            lease_expires_at=lease_until,
            generation=WorkflowStep.generation + 1,
            started_at=func.coalesce(WorkflowStep.started_at, now),
        )
    )
    if kept is None:
        session.add(
            WorkflowAttempt(tenant_id=run.tenant_id, step_id=step_id, number=number, started_at=now)
        )
    await session.flush()
    claimed = await get_step(session, step_id)
    assert claimed is not None
    return run, claimed, number


async def finish_attempt(
    session: AsyncSession,
    *,
    step_id: uuid.UUID,
    status: AttemptStatus,
    now: datetime,
    error_class: str | None = None,
    error_message: str | None = None,
) -> None:
    await session.execute(
        update(WorkflowAttempt)
        .where(WorkflowAttempt.step_id == step_id, WorkflowAttempt.status == "running")
        .values(status=status, ended_at=now, error_class=error_class, error_message=error_message)
    )


async def mark_send_intent(session: AsyncSession, *, step_id: uuid.UUID, now: datetime) -> None:
    """Executors call this before a write leaves Daimon: an attempt lost after it is `unknown`."""
    await session.execute(
        update(WorkflowAttempt)
        .where(WorkflowAttempt.step_id == step_id, WorkflowAttempt.status == "running")
        .values(send_intent_at=now)
    )


async def running_attempt(session: AsyncSession, step_id: uuid.UUID) -> AttemptRow | None:
    orm = await session.scalar(
        select(WorkflowAttempt).where(
            WorkflowAttempt.step_id == step_id, WorkflowAttempt.status == "running"
        )
    )
    return None if orm is None else AttemptRow.model_validate(orm)


async def get_attempt(session: AsyncSession, attempt_id: uuid.UUID) -> AttemptRow | None:
    orm = await session.get(WorkflowAttempt, attempt_id)
    return None if orm is None else AttemptRow.model_validate(orm)


async def set_attempt_session(
    session: AsyncSession,
    *,
    attempt_id: uuid.UUID,
    session_id: str,
    now: datetime,
    first_only: bool = False,
) -> bool:
    """Saved before the first send, so a lost worker's successor can reattach. A deciding
    attempt (`first_only`) takes one only while it runs and only its first; whether it was
    saved."""
    wanted = [WorkflowAttempt.id == attempt_id]
    if first_only:
        wanted += [WorkflowAttempt.status == "running", WorkflowAttempt.session_id.is_(None)]
    result = await session.execute(
        update(WorkflowAttempt).where(*wanted).values(session_id=session_id, send_intent_at=now)
    )
    return typed(CursorResult[Any], result).rowcount == 1


async def mark_taint(session: AsyncSession, *, step_id: uuid.UUID, taint: str) -> None:
    """Add a JSON path to the step's untrusted paths."""
    current = await session.scalar(select(WorkflowStep.taint).where(WorkflowStep.id == step_id))
    if current is not None and taint not in current:
        await session.execute(
            update(WorkflowStep).where(WorkflowStep.id == step_id).values(taint=[*current, taint])
        )


async def set_lane(session: AsyncSession, *, step_id: uuid.UUID, lane: str) -> None:
    await session.execute(update(WorkflowStep).where(WorkflowStep.id == step_id).values(lane=lane))


async def lane_busy(
    session: AsyncSession, *, run_id: uuid.UUID, lane: str, step_id: uuid.UUID
) -> bool:
    """Whether another step of the run holds `lane`: running, or parked on a question its
    session is still waiting on (one turn at a time a session)."""
    other = await session.scalar(
        select(WorkflowStep.id).where(
            WorkflowStep.run_id == run_id,
            WorkflowStep.lane == lane,
            or_(
                WorkflowStep.status == "running",
                and_(WorkflowStep.status == "waiting", WorkflowStep.waiting_reason == "question"),
            ),
            WorkflowStep.id != step_id,
        )
    )
    return other is not None


async def files_before(session: AsyncSession, step_id: uuid.UUID) -> list[str] | None:
    """What the step's lane held before its first turn (`LaneFiles`), if that was saved."""
    return await session.scalar(select(WorkflowStep.files_before).where(WorkflowStep.id == step_id))


async def save_files_before(
    session: AsyncSession, *, step_id: uuid.UUID, keys: Collection[str]
) -> None:
    """Save the step's snapshot once: a later attempt keeps the first."""
    await session.execute(
        update(WorkflowStep)
        .where(WorkflowStep.id == step_id, WorkflowStep.files_before.is_(None))
        .values(files_before=sorted(keys))
    )


def _open_lanes_with_sessions(
    tenant_id: uuid.UUID, run_states: tuple[str, ...]
) -> tuple[ColumnElement[bool], ...]:
    return (
        WorkflowLane.tenant_id == tenant_id,
        WorkflowLane.status == "open",
        WorkflowLane.session_id.is_not(None),
        WorkflowLane.run_id.in_(
            select(WorkflowRun.id).where(
                WorkflowRun.tenant_id == tenant_id, WorkflowRun.status.in_(run_states)
            )
        ),
    )


async def count_resumable_lanes(session: AsyncSession, *, tenant_id: uuid.UUID) -> int:
    """Count open lanes with saved sessions in active runs."""
    return int(
        await session.scalar(
            select(func.count())
            .select_from(WorkflowLane)
            .where(*_open_lanes_with_sessions(tenant_id, ACTIVE_RUN_STATES))
        )
        or 0
    )


async def archive_retryable_lanes(
    session: AsyncSession, *, tenant_id: uuid.UUID, dry_run: bool
) -> int:
    """Make failed or timed-out runs retry with fresh sessions. Keep usage attribution."""
    eligible = _open_lanes_with_sessions(tenant_id, ("failed", "timed_out"))
    if dry_run:
        return int(
            await session.scalar(select(func.count()).select_from(WorkflowLane).where(*eligible))
            or 0
        )
    archived = (
        update(WorkflowLane)
        .where(*eligible)
        .values(status="archived")
        .returning(WorkflowLane.id)
        .cte("archived")
    )
    return int(await session.scalar(select(func.count()).select_from(archived)) or 0)


async def get_lane(session: AsyncSession, *, run_id: uuid.UUID, lane: str) -> str | None:
    """The open session of a lane, if one was created."""
    return await session.scalar(
        select(WorkflowLane.session_id).where(
            WorkflowLane.run_id == run_id,
            WorkflowLane.lane_key == lane,
            WorkflowLane.status == "open",
        )
    )


async def put_lane(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    lane: str,
    agent_id: str,
    session_id: str | None,
) -> None:
    """Open (or replace) a lane's session; None archives it, so the next step starts fresh."""
    stmt = insert(WorkflowLane).values(
        tenant_id=tenant_id, run_id=run_id, lane_key=lane, agent_id=agent_id, session_id=session_id
    )
    await session.execute(
        stmt.on_conflict_do_update(
            constraint="uq_workflow_lanes_key",
            set_={
                "agent_id": agent_id,
                "session_id": session_id,
                "status": "open" if session_id else "archived",
            },
        )
    )


async def add_activity(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    step_id: uuid.UUID,
    kind: Literal["message", "tool", "note"],
    text: str,
    tool: str | None = None,
    now: datetime,
) -> None:
    """One line on the step's activity, bounded per step (`ACTIVITY_LIMIT`)."""
    count = await session.scalar(
        select(func.count()).where(
            WorkflowStepActivity.step_id == step_id, WorkflowStepActivity.call_id.is_(None)
        )
    )
    if (count or 0) >= ACTIVITY_LIMIT:
        return
    session.add(
        WorkflowStepActivity(
            tenant_id=tenant_id, step_id=step_id, kind=kind, text=text[:500], tool=tool, at=now
        )
    )


async def save_call(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    step_id: uuid.UUID,
    call_id: str,
    tool: str,
    arguments: str,
    outcome: CallOutcome | None,
    approved: tuple[uuid.UUID | None, ApprovedHow] | None,
    now: datetime,
) -> None:
    """A tool call of a step: one row each, settled once when the call ends. A step
    has one worker, which saves one at a time."""
    mine = WorkflowStepActivity.step_id == step_id
    by, how = approved or (None, None)
    row = await session.scalar(
        select(WorkflowStepActivity).where(mine, WorkflowStepActivity.call_id == call_id)
    )
    if row is None:
        calls = select(func.count()).where(mine, WorkflowStepActivity.call_id.is_not(None))
        count = await session.scalar(calls) or 0
        if count > CALL_LIMIT:
            return
        row = WorkflowStepActivity(tenant_id=tenant_id, step_id=step_id, call_id=call_id, at=now)
        session.add(row)
        if count == CALL_LIMIT:  # counted from now on, so it is said once
            row.call_id, row.kind = "over_limit", "note"
            row.text = "Later tool calls of this step are not kept."
            await session.flush()
            return
        row.kind, row.text, row.tool = "tool", tool.partition("/")[2], tool
        row.arguments = arguments
    if row.outcome is None:
        row.outcome, row.approved_by_account_id, row.approved_how = outcome, by, how
    await session.flush()


async def list_activity(session: AsyncSession, step_id: uuid.UUID) -> list[ActivityRow]:
    """The step's activity lines and tool calls, oldest first."""
    rows = await session.scalars(
        select(WorkflowStepActivity)
        .where(WorkflowStepActivity.step_id == step_id)
        .order_by(WorkflowStepActivity.id)
    )
    return [ActivityRow.model_validate(orm) for orm in rows]


async def list_attempts(session: AsyncSession, step_id: uuid.UUID) -> list[AttemptRow]:
    rows = await session.scalars(
        select(WorkflowAttempt)
        .where(WorkflowAttempt.step_id == step_id)
        .order_by(WorkflowAttempt.number)
    )
    return [AttemptRow.model_validate(orm) for orm in rows]


async def list_attempt_costs(
    session: AsyncSession, run_id: uuid.UUID
) -> list[tuple[str, int, int | None, datetime, Decimal, bool]]:
    """Each attempt's step (node, visit, item), start, cost and whether that holds an
    estimate, oldest first."""
    rows = await session.execute(
        select(
            WorkflowStep.node_id,
            WorkflowStep.visit,
            WorkflowStep.item_index,
            WorkflowAttempt.started_at,
            WorkflowAttempt.cost_usd,
            WorkflowAttempt.estimates > 0,
        )
        .join(WorkflowStep, WorkflowStep.id == WorkflowAttempt.step_id)
        .where(WorkflowStep.run_id == run_id)
        .order_by(WorkflowAttempt.started_at)
    )
    return list(rows.tuples())


async def renew_leases(
    session: AsyncSession, *, owner: str, held: Mapping[uuid.UUID, int], until: datetime
) -> set[uuid.UUID]:
    """Extend the leases `owner` still holds at those generations; the rest were lost."""
    if not held:
        return set()
    rows = await session.scalars(
        update(WorkflowStep)
        .where(
            WorkflowStep.lease_owner == owner,
            WorkflowStep.status == "running",
            func.row(WorkflowStep.id, WorkflowStep.generation).in_(
                [func.row(step_id, gen) for step_id, gen in held.items()]
            ),
        )
        .values(lease_expires_at=until)
        .returning(WorkflowStep.id)
    )
    return set(rows)


async def expired_leases(session: AsyncSession, *, now: datetime, limit: int) -> list[uuid.UUID]:
    rows = await session.scalars(
        select(WorkflowStep.id)
        .where(WorkflowStep.status == "running", WorkflowStep.lease_expires_at < now)
        .order_by(WorkflowStep.lease_expires_at)
        .limit(limit)
    )
    return list(rows)


async def lock_step(session: AsyncSession, step_id: uuid.UUID) -> StepRow | None:
    """The step's row, locked; the caller locked its run first."""
    stmt = select(WorkflowStep).where(WorkflowStep.id == step_id).with_for_update()
    orm = (
        await session.execute(stmt.execution_options(populate_existing=True))
    ).scalar_one_or_none()
    return None if orm is None else StepRow.model_validate(orm)


async def run_of_step(session: AsyncSession, step_id: uuid.UUID) -> uuid.UUID | None:
    return await session.scalar(select(WorkflowStep.run_id).where(WorkflowStep.id == step_id))


# --- waits ---


async def open_wait(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    step_id: uuid.UUID,
    kind: str,
    expires_at: datetime | None,
    remind_at: datetime | None,
    now: datetime,
    next_check_at: datetime | None = None,
    shown: dict[str, Any] | None = None,
    addressees: Sequence[str] = (),
    deliver: str | None = None,
    min_approvals: int = 1,
    event_source: str | None = None,
    event_key: str | None = None,
) -> WaitRow:
    orm = WorkflowWait(
        shown=shown,
        addressees=list(addressees),
        deliver=deliver,
        min_approvals=min_approvals,
        event_source=event_source,
        event_key=event_key,
        tenant_id=tenant_id,
        run_id=run_id,
        step_id=step_id,
        kind=kind,
        expires_at=expires_at,
        remind_at=remind_at,
        next_check_at=next_check_at,
        opened_at=now,
    )
    session.add(orm)
    await session.flush()
    await session.refresh(orm)
    return WaitRow.model_validate(orm)


async def due_waits(
    session: AsyncSession, *, kind: str, now: datetime, limit: int
) -> list[WaitRow]:
    """Open waits of `kind` whose recheck or expiry is due."""
    rows = await session.scalars(
        select(WorkflowWait)
        .where(
            WorkflowWait.status == "waiting",
            WorkflowWait.kind == kind,
            WorkflowWait.tenant_id.in_(live_tenant_ids()),
            (WorkflowWait.remind_at <= now) | (WorkflowWait.expires_at <= now),
        )
        .order_by(WorkflowWait.opened_at)
        .limit(limit)
    )
    return [WaitRow.model_validate(orm) for orm in rows]


async def due_poll_waits(session: AsyncSession, *, now: datetime, limit: int) -> list[WaitRow]:
    """Open poll waits whose next check is due and that have not passed their timeout."""
    rows = await session.scalars(
        select(WorkflowWait)
        .where(
            WorkflowWait.status == "waiting",
            WorkflowWait.kind == "poll",
            WorkflowWait.tenant_id.in_(live_tenant_ids()),
            WorkflowWait.next_check_at <= now,
            (WorkflowWait.expires_at.is_(None)) | (WorkflowWait.expires_at > now),
        )
        .order_by(WorkflowWait.next_check_at)
        .limit(limit)
    )
    return [WaitRow.model_validate(orm) for orm in rows]


async def set_next_check(session: AsyncSession, wait_id: uuid.UUID, at: datetime) -> None:
    await session.execute(
        update(WorkflowWait).where(WorkflowWait.id == wait_id).values(next_check_at=at)
    )


async def set_remind_at(session: AsyncSession, wait_id: uuid.UUID, remind_at: datetime) -> None:
    await session.execute(
        update(WorkflowWait).where(WorkflowWait.id == wait_id).values(remind_at=remind_at)
    )


async def close_waits(
    session: AsyncSession,
    *,
    status: Literal["completed", "timed_out", "cancelled"],
    now: datetime,
    step_id: uuid.UUID | None = None,
    run_id: uuid.UUID | None = None,
) -> list[uuid.UUID]:
    """Close the open waits of a step or a whole run; returns their ids."""
    where = [WorkflowWait.status == "waiting"]
    where.append(WorkflowWait.step_id == step_id if step_id else WorkflowWait.run_id == run_id)
    rows = await session.scalars(
        update(WorkflowWait)
        .where(and_(*where))
        .values(status=status, closed_at=now)
        .returning(WorkflowWait.id)
    )
    return list(rows)


# --- runs the loops pick up ---


async def count_active_runs(
    session: AsyncSession,
    *,
    workflow_id: uuid.UUID,
    concurrency_key: str | None = None,
    statuses: Sequence[str] = ("running", "waiting"),
    mode: Literal["live", "test"] | None = None,
) -> int:
    """Runs of the workflow in `statuses`; with a key, only the runs holding that key, and
    with a mode, only live or only test runs, so a test never competes with a live run."""
    stmt = select(func.count()).where(
        WorkflowRun.workflow_id == workflow_id, WorkflowRun.status.in_(statuses)
    )
    if mode is not None:
        stmt = stmt.where(WorkflowRun.mode == mode)
    if concurrency_key is not None:
        stmt = stmt.where(WorkflowRun.concurrency_key == concurrency_key)
    return await session.scalar(stmt) or 0


async def active_run_ids(
    session: AsyncSession,
    *,
    workflow_id: uuid.UUID,
    concurrency_key: str | None,
    mode: Literal["live", "test"],
) -> list[uuid.UUID]:
    stmt = select(WorkflowRun.id).where(
        WorkflowRun.workflow_id == workflow_id,
        WorkflowRun.status.in_(("running", "waiting")),
        WorkflowRun.mode == mode,
    )
    if concurrency_key is not None:
        stmt = stmt.where(WorkflowRun.concurrency_key == concurrency_key)
    return list(await session.scalars(stmt.order_by(WorkflowRun.created_at)))


async def latest_child(session: AsyncSession, step_id: uuid.UUID) -> RunRow | None:
    """The newest run a Workflow step (or item) started."""
    orm = await session.scalar(
        select(WorkflowRun)
        .where(WorkflowRun.parent_step_id == step_id)
        .order_by(WorkflowRun.created_at.desc())
        .limit(1)
        .execution_options(populate_existing=True)
    )
    return None if orm is None else RunRow.model_validate(orm)


async def parents_of_ended_children(session: AsyncSession, *, limit: int) -> list[uuid.UUID]:
    """Workflow steps waiting on a child run that has ended."""
    rows = await session.scalars(
        select(WorkflowStep.id)
        .join(WorkflowRun, WorkflowRun.parent_step_id == WorkflowStep.id)
        .where(
            WorkflowStep.status == "waiting",
            WorkflowStep.waiting_reason == "event",
            WorkflowRun.status.not_in(ACTIVE_RUN_STATES),
        )
        .distinct()
        .limit(limit)
    )
    return list(rows)


async def orphaned_children(session: AsyncSession, *, limit: int) -> list[uuid.UUID]:
    """Active child runs whose calling step has ended (its run was cancelled or moved on)."""
    rows = await session.scalars(
        select(WorkflowRun.id)
        .join(WorkflowStep, WorkflowStep.id == WorkflowRun.parent_step_id)
        .where(
            WorkflowRun.status.in_(ACTIVE_RUN_STATES),
            WorkflowStep.status.in_(("succeeded", "failed", "skipped", "cancelled")),
        )
        .limit(limit)
    )
    return list(rows)


#: How a live run ends when it ran to an end; a cancelled run was stopped by a person.
RUN_ENDS: Final = ("succeeded", "failed", "timed_out")


async def last_ended(
    session: AsyncSession, *, workflow_id: uuid.UUID, before: uuid.UUID | None = None
) -> RunRow | None:
    """The workflow's last ended live run other than `before` (cancelled runs left out)."""
    orm = await session.scalar(
        select(WorkflowRun)
        .where(
            WorkflowRun.workflow_id == workflow_id,
            WorkflowRun.id != before if before is not None else true(),
            WorkflowRun.mode == "live",
            WorkflowRun.status.in_(RUN_ENDS),
        )
        .order_by(WorkflowRun.ended_at.desc().nulls_last(), WorkflowRun.number.desc())
        .limit(1)
    )
    return None if orm is None else RunRow.model_validate(orm)


async def previous_end(
    session: AsyncSession, *, workflow_id: uuid.UUID, before: uuid.UUID
) -> str | None:
    """How the workflow's last other ended live run ended (cancelled runs left out)."""
    run = await last_ended(session, workflow_id=workflow_id, before=before)
    return None if run is None else run.status


async def last_succeeded(session: AsyncSession, *, workflow_id: uuid.UUID) -> RunRow | None:
    """The workflow's latest succeeded live run (`workflow.last_run`)."""
    orm = await session.scalar(
        select(WorkflowRun)
        .where(
            WorkflowRun.workflow_id == workflow_id,
            WorkflowRun.mode == "live",
            WorkflowRun.status == "succeeded",
        )
        .order_by(WorkflowRun.ended_at.desc().nulls_last(), WorkflowRun.number.desc())
        .limit(1)
    )
    return None if orm is None else RunRow.model_validate(orm)


async def queued_runs(session: AsyncSession, *, limit: int) -> list[uuid.UUID]:
    rows = await session.scalars(
        select(WorkflowRun.id)
        .where(WorkflowRun.status == "queued", WorkflowRun.tenant_id.in_(live_tenant_ids()))
        .order_by(WorkflowRun.created_at)
        .limit(limit)
    )
    return list(rows)


async def overdue_runs(session: AsyncSession, *, now: datetime, limit: int) -> list[uuid.UUID]:
    rows = await session.scalars(
        select(WorkflowRun.id)
        .where(
            WorkflowRun.status.in_(ACTIVE_RUN_STATES),
            WorkflowRun.deadline_at < now,
            # A paused run is not timed out while its workspace is archived.
            WorkflowRun.tenant_id.in_(live_tenant_ids()),
        )
        .order_by(WorkflowRun.deadline_at)
        .limit(limit)
    )
    return list(rows)


async def over_budget_runs(session: AsyncSession, *, limit: int) -> list[uuid.UUID]:
    rows = await session.scalars(
        select(WorkflowRun.id)
        .where(
            WorkflowRun.status.in_(ACTIVE_RUN_STATES),
            WorkflowRun.cost_usd >= WorkflowRun.budget_usd,
        )
        .limit(limit)
    )
    return list(rows)


async def finished_runs_before(
    session: AsyncSession, *, tenant_id: uuid.UUID, now: datetime, days: int, limit: int
) -> list[uuid.UUID]:
    """Finished runs older than `days`, or than their spec's own shorter `retention_days`: a
    test run's own draft, else its version's."""
    own = case(
        (
            WorkflowRun.mode == "test",
            WorkflowRun.test_options[("spec", "retention_days")].as_integer(),
        ),
        else_=WorkflowVersion.spec["retention_days"].as_integer(),
    )
    # LEAST skips a NULL: a spec without its own keeps the workspace's.
    kept = func.make_interval(0, 0, 0, func.least(own, days))
    rows = await session.scalars(
        select(WorkflowRun.id)
        .outerjoin(
            WorkflowVersion,
            and_(
                WorkflowVersion.workflow_id == WorkflowRun.workflow_id,
                WorkflowVersion.number == WorkflowRun.version,
            ),
        )
        .where(
            WorkflowRun.tenant_id == tenant_id,
            WorkflowRun.status.not_in(ACTIVE_RUN_STATES),
            WorkflowRun.ended_at < literal(now) - kept,
        )
        .limit(limit)
    )
    return list(rows)


async def tenants_with_finished_runs(session: AsyncSession) -> list[uuid.UUID]:
    rows = await session.scalars(
        select(WorkflowRun.tenant_id).where(WorkflowRun.status.not_in(ACTIVE_RUN_STATES)).distinct()
    )
    return list(rows)


async def delete_runs(session: AsyncSession, run_ids: Sequence[uuid.UUID]) -> None:
    """Delete runs with their steps, waits, ledger and staged files (the ledger guard lets a
    cascade pass)."""
    if run_ids:
        await delete_run_uploads(session, runs=WorkflowRun.id.in_(run_ids))
        await session.execute(delete(WorkflowRun).where(WorkflowRun.id.in_(run_ids)))


# --- grants ---


class GrantRow(_Row):
    id: uuid.UUID
    kind: str
    node_id: str | None
    pins: dict[str, Any] | None
    tool: str | None = None
    params: dict[str, Any] | None = None
    approved_by_account_id: uuid.UUID | None = None


async def live_grants(
    session: AsyncSession, *, workflow_id: uuid.UUID, version: int
) -> list[GrantRow]:
    rows = await session.scalars(
        select(WorkflowGrant).where(
            WorkflowGrant.workflow_id == workflow_id,
            WorkflowGrant.version == version,
            WorkflowGrant.revoked_at.is_(None),
        )
    )
    return [GrantRow.model_validate(orm) for orm in rows]


async def ever_granted(
    session: AsyncSession, *, workflow_id: uuid.UUID, version: int, kind: str, node_id: str
) -> bool:
    """Whether the version ever held a `kind` grant for `node_id`, a revoked one included."""
    found = await session.scalar(
        select(WorkflowGrant.id)
        .where(
            WorkflowGrant.workflow_id == workflow_id,
            WorkflowGrant.version == version,
            WorkflowGrant.kind == kind,
            WorkflowGrant.node_id == node_id,
        )
        .limit(1)
    )
    return found is not None


async def pin_grant(
    session: AsyncSession, grant_id: uuid.UUID, key: str, pin: dict[str, Any]
) -> None:
    """Record what a live grant covers under `pins[key]`, once: a pin already set stays."""
    await session.execute(
        update(WorkflowGrant)
        .where(WorkflowGrant.id == grant_id, ~WorkflowGrant.pins.has_key(key))
        .values(pins=WorkflowGrant.pins.op("||")(literal({key: pin}, JSONB)))
    )


async def revoke_grant(session: AsyncSession, grant_id: uuid.UUID, reason: str) -> None:
    await session.execute(
        update(WorkflowGrant)
        .where(WorkflowGrant.id == grant_id, WorkflowGrant.revoked_at.is_(None))
        .values(revoked_at=func.now(), revoked_reason=reason)
    )
