"""Triggers on the engine's side: schedule slots become events, and accepted events become
runs through `runs.start_run`, the one way any trigger starts a run.

An event is a webhook delivery (already verified and mapped by `ingress`), a schedule
slot or another workflow's finished run. Here each passes the trigger's filter, debounce
and daily spend cap, then starts a live run as the live version's publisher, or a test
run of the draft as the editor who listened. Payload values are untrusted inputs.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import UTC, datetime, time, timedelta
from decimal import Decimal
from typing import Any, Final
from zoneinfo import ZoneInfo

import structlog
from daimon.core.billing_panel import fmt_usd
from daimon.core.config import Settings
from daimon.core.routine_move import RoutineFreshnessSettings
from daimon.core.stores import workflow_runs, workflows
from daimon.core.stores import workflow_triggers as store
from daimon.core.stores.workflow_runs import RunRow
from daimon.core.stores.workflow_triggers import EventRow, TriggerRow
from daimon.core.workflows import gate, runs
from daimon.core.workflows.access import may_run
from daimon.core.workflows.clock import add_duration
from daimon.core.workflows.expressions import ExpressionError, evaluate, render
from daimon.core.workflows.preflight import Refusal
from daimon.core.workflows.runs import Sessions
from daimon.core.workflows.spec import CallTrigger, Spec, parse_spec
from daimon.core.workflows.taint import UNTRUSTED_TRIGGERS
from pydantic import JsonValue, ValidationError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

#: A slot older than this when the loop sees it is missed (`catch_up` decides): by default
#: the routines' window, `DAIMON_SCHEDULER__MAX_AGE_S`, which the scheduler passes.
FRESHNESS: Final = timedelta(seconds=RoutineFreshnessSettings.model_fields["max_age_s"].default)
#: The daily spend cap of a webhook or event trigger that names none.
DEFAULT_SPEND_CAP_USD: Final = Decimal(20)
_BATCH: Final = 50
log = structlog.get_logger(__name__)


class MappingError(ValueError):
    """A trigger's mapping or filter failed on one payload; the text is for the person."""


def map_inputs(
    template: JsonValue, context: Mapping[str, JsonValue], *, now: datetime
) -> dict[str, JsonValue]:
    """The run's inputs from a trigger's mapping; without one the payload is the inputs."""
    if template is None:
        value = context.get("payload", context.get("event"))
    else:
        try:
            value = render(template, context, now=now)
        except ExpressionError as err:
            raise MappingError(str(err)) from err
    if not isinstance(value, dict):
        raise MappingError("The mapping must give an object of inputs")
    return value


def passes(source: str | None, context: Mapping[str, JsonValue], *, now: datetime) -> bool:
    """A trigger's `start_when` or `match` filter; none passes everything."""
    if not source:
        return True
    try:
        if "${{" in source:
            return render(source, context, now=now) is True
        return evaluate(source, context, now=now) is True
    except ExpressionError as err:
        raise MappingError(str(err)) from err


def _day_start(now: datetime, zone: str | None) -> datetime:
    """Midnight of `now`'s day in `zone` (UTC when unset): the cap's day is the workflow's."""
    tz = ZoneInfo(zone) if zone else UTC
    return datetime.combine(now.astimezone(tz).date(), time(), tzinfo=tz)


# --- the schedules loop ---


async def fire_schedules(sm: Sessions, *, now: datetime, max_age: timedelta = FRESHNESS) -> int:
    """Due slots become accepted events keyed by slot, so a slot never fires twice."""
    async with sm.begin() as session:
        due = await store.claim_due_schedules(session, now=now, max_age=max_age, limit=_BATCH)
        for trigger, slot in due:
            spec = trigger.live or {}
            given = spec.get("with")
            await store.record_event(
                session,
                trigger=trigger,
                status="accepted",
                received_at=now,
                delivery_id=f"slot:{slot.isoformat()}",
                verified=True,
                inputs=given if isinstance(given, dict) else {},  # pyright: ignore[reportUnknownArgumentType]  # JSONB
            )
        if due:
            await session.execute(select(func.pg_notify(runs.START_CHANNEL, "schedule")))
    return len(due)


# --- the starts loop ---


async def _spec_for(
    session: AsyncSession, trigger: TriggerRow, test: bool
) -> tuple[Spec, bool] | None:
    """The spec an event starts (draft for a test), and whether someone other than its maker
    last set its data."""
    workflow = await workflows.get_workflow(
        session, tenant_id=trigger.tenant_id, workflow_id=trigger.workflow_id
    )
    if workflow is None:
        return None
    if test:
        try:
            return parse_spec(workflow.draft_spec), False
        except ValidationError:
            return None
    if workflow.live_version is None:
        return None
    live = await workflows.get_version(
        session, tenant_id=trigger.tenant_id, workflow_id=workflow.id, number=workflow.live_version
    )
    assert live is not None, "the live version exists"
    vouched = (live.published_by_account_id, live.approved_by_account_id)
    return parse_spec(live.spec), live.maker_account_id not in vouched


def _trigger_spec(spec: Spec, key: str) -> dict[str, Any]:
    found = next((t for t in spec.triggers or [] if t.id == key), None)
    return found.model_dump(by_alias=True, exclude_none=True) if found else {}


async def _hold(
    session: AsyncSession,
    trigger: TriggerRow,
    spec: Spec,
    event: EventRow,
    inputs: dict[str, Any],
    now: datetime,
) -> str | None:
    """`debounce`: wait until the key is quiet. 'later' keeps the event, 'superseded'
    skips it for a newer one with the same key, None starts it."""
    concurrency = spec.concurrency
    if concurrency is None or concurrency.on_conflict != "debounce" or event.test:
        return None
    key_of = await runs.keyer(
        session,
        tenant_id=trigger.tenant_id,
        workflow_id=trigger.workflow_id,
        spec=spec,
        trigger_kind=trigger.kind,
        trigger_key=trigger.trigger_key,
        now=now,
    )
    key = key_of(inputs)
    for newer in await store.accepted_after(session, event):
        if key_of(newer.inputs or {}) == key:
            return "superseded"
    quiet_until = add_duration(event.received_at, concurrency.debounce or "1m", spec.timezone)
    return "later" if quiet_until > now else None


async def _over_cap(
    session: AsyncSession,
    trigger: TriggerRow,
    config: Mapping[str, Any],
    spec: Spec,
    now: datetime,
) -> bool:
    """The trigger's runs today reached its cap; the owner hears once a day."""
    asked = config.get("spend_cap_usd")
    cap = Decimal(str(asked)) if isinstance(asked, int | float) else DEFAULT_SPEND_CAP_USD
    since = _day_start(now, config.get("timezone") or spec.timezone)
    spent = await store.committed_spend(
        session, workflow_id=trigger.workflow_id, trigger_key=trigger.trigger_key, since=since
    )
    if spent < cap:
        return False
    topic = f"spend_cap:{trigger.trigger_key}"
    if not await store.notice_sent_since(
        session, workflow_id=trigger.workflow_id, topic=topic, since=since
    ):
        await store.add_owner_notice(
            session,
            tenant_id=trigger.tenant_id,
            workflow_id=trigger.workflow_id,
            topic=topic,
            text=(
                f"The {trigger.trigger_key} trigger reached its {fmt_usd(cap)} daily limit and is "
                "paused until tomorrow. Raise its limit to start more runs today."
            ),
        )
    return True


#: Trigger kinds behind their own feature flag (`WorkflowFeatures` field).
_FEATURE_OF: Final = {"poll": "polls", "mention": "mentions"}


async def _start_one(
    sm: Sessions,
    settings: Settings,
    session: AsyncSession,
    event: EventRow,
    trigger: TriggerRow,
    now: datetime,
) -> RunRow | Refusal | str | None:
    """A run, a refusal, a skip reason, or None to keep the event for later."""
    found = await _spec_for(session, trigger, event.test)
    if found is None:
        return Refusal("not_published", "No live version")
    spec, edited = found
    if (flag := _FEATURE_OF.get(trigger.kind)) and not event.test:
        features = await gate.home_features(
            sm, settings, trigger.tenant_id, trigger.workflow_id, spec
        )
        if features is None or not (features.enabled and getattr(features, flag)):
            return f"{flag}_off"
    config = _trigger_spec(spec, trigger.trigger_key)
    if not config or config.get("kind") != trigger.kind:
        return Refusal("not_found", "This trigger is not in the version")
    inputs = event.inputs or {}
    depth = 0
    payload: dict[str, JsonValue] = event.payload or {}
    if trigger.kind == "mention":
        # The chat message it came from; `claim_mention` checked its author may run it.
        context: dict[str, JsonValue] = {
            "message": payload.get("message"),
            "thread": payload.get("thread"),
            "trigger": {"id": trigger.trigger_key},
        }
        try:
            if not passes(config.get("match"), context, now=now):
                return "no_match"
            mapping = config.get("inputs")
            inputs = (
                {"message": context["message"], "thread": context["thread"]}
                if mapping is None
                else map_inputs(mapping, context, now=now)
            )
        except MappingError as err:
            return Refusal("invalid_inputs", str(err))
    if trigger.kind == "event":
        context = {"event": payload, "trigger": {"id": trigger.trigger_key}}
        try:
            if not passes(config.get("match"), context, now=now):
                return "no_match"
            inputs = map_inputs(config.get("inputs"), context, now=now)
        except MappingError as err:
            return Refusal("invalid_inputs", str(err))
        found_depth = payload.get("depth")
        depth = found_depth if isinstance(found_depth, int) else 1
    try:
        held = await _hold(session, trigger, spec, event, inputs, now)
    except ExpressionError as err:
        return Refusal("invalid_inputs", f"The concurrency key failed: {err}")
    if held == "later" and trigger.kind != "mention":
        return None
    if held is not None:  # a mention answers now: one that must wait stays chat
        return "held" if held == "later" else held
    if (
        not event.test
        and trigger.kind in UNTRUSTED_TRIGGERS
        and await _over_cap(session, trigger, config, spec, now)
    ):
        return "spend_cap"
    triggered_by: dict[str, Any] = {
        "kind": trigger.kind,
        "trigger_id": str(trigger.id),
        "event_id": str(event.id),
    }
    if trigger.kind == "mention" and (author := payload.get("run_as")):
        triggered_by["account_id"] = str(author)  # who may approve as the starter
    if trigger.kind == "event":
        triggered_by["depth"] = depth
    return await runs.start_run(
        sm,
        settings,
        tenant_id=trigger.tenant_id,
        start=runs.Start(
            workflow_id=trigger.workflow_id,
            run_as_account_id=trigger.listener if event.test else None,
            triggered_by=triggered_by,
            trigger_kind=trigger.kind,
            trigger_key=trigger.trigger_key,
            inputs=inputs,
            mode="test" if event.test else "live",
            # Values someone else set reach the maker's steps as outside data.
            untrusted_inputs=edited or trigger.kind in UNTRUSTED_TRIGGERS,
            origin=_origin(payload) if trigger.kind == "mention" else None,
        ),
        now=now,
    )


def _origin(payload: Mapping[str, JsonValue]) -> dict[str, Any] | None:
    origin = payload.get("origin")
    return dict(origin) if isinstance(origin, dict) else None


async def settle_event(
    sm: Sessions,
    settings: Settings,
    session: AsyncSession,
    event: EventRow,
    trigger: TriggerRow,
    now: datetime,
) -> RunRow | None:
    """Start one event's run and mark the event; the run when one started. A run already
    started for it (the mark was lost to a crash) is marked, not started again."""
    if (run_id := await workflow_runs.run_of_event(session, event.id)) is not None:
        await store.mark_event(session, event.id, status="started", run_id=run_id)
        return None
    result = await _start_one(sm, settings, session, event, trigger, now)
    if result is None:
        return None
    if isinstance(result, str):
        await store.mark_event(session, event.id, status="skipped", reason=result)
    elif isinstance(result, Refusal):
        status = "skipped" if result.reason == "skipped" else "rejected"
        await store.mark_event(
            session, event.id, status=status, reason=result.reason, message=result.message
        )
        if status == "rejected":
            await _refused(session, event, trigger, result, now)
    else:
        await store.mark_event(session, event.id, status="started", run_id=result.id)
        return result
    return None


async def _refused(
    session: AsyncSession, event: EventRow, trigger: TriggerRow, why: Refusal, now: datetime
) -> None:
    """A refused event is logged, and the owner hears why once a day (not for a test)."""
    log.warning(
        "trigger.refused",
        event_id=str(event.id),
        trigger_id=str(trigger.id),
        workflow_id=str(trigger.workflow_id),
        kind=trigger.kind,
        reason=why.reason,
    )
    if event.test:
        return
    await store.notify_owner_once(
        session,
        tenant_id=trigger.tenant_id,
        workflow_id=trigger.workflow_id,
        reason=why.reason,
        text=f"The {trigger.trigger_key} trigger could not start a run: {why.message}",
        now=now,
    )


async def start_from_events(sm: Sessions, settings: Settings, *, now: datetime) -> int:
    """Turn accepted trigger events into runs; each is marked started, skipped or rejected.

    Each event has its own savepoint. One that raises (a bug, a payload no expression can
    read) is rejected as `failed` and the batch goes on: the starts loop is shared by every
    workspace, and an event left accepted would raise again on every tick."""
    started = 0
    async with sm.begin() as session:
        for event, trigger in await store.claim_accepted_events(session, limit=_BATCH):
            try:
                async with session.begin_nested():
                    run = await settle_event(sm, settings, session, event, trigger, now)
                    started += run is not None
            except Exception as err:  # named boundary: one event never stops the shared loop
                log.exception(
                    "workflow_event.start_failed", event_id=str(event.id), error=type(err).__name__
                )
                await store.mark_event(session, event.id, status="rejected", reason="failed")
    return started


# --- the call trigger ---


async def start_called(
    sm: Sessions,
    settings: Settings,
    *,
    parent: RunRow,
    workflow_id: uuid.UUID,
    inputs: dict[str, Any],
    now: datetime,
    parent_step_id: uuid.UUID | None = None,
    version: int | None = None,
    step_left: Decimal | None = None,
) -> RunRow | Refusal:
    """A child run of a workflow with a call trigger, from a Workflow node of `parent`.

    `version` pins a published version (the live one by default). A test run's child is a
    test run too, so a test never writes for real through a call. The child's budget is at
    most what the parent run and its calling step (`step_left`) have left.
    """
    cap = parent.budget_usd - parent.cost_usd
    cap = cap if step_left is None else min(cap, step_left)
    if cap <= 0:
        return Refusal("over_budget", "This run has no budget left to call that workflow.")
    depth = runs.chain_depth(parent) + 1
    if depth > runs.MAX_CHAIN_DEPTH:
        return Refusal(
            "too_deep", f"Workflows can call others {runs.MAX_CHAIN_DEPTH} deep at most."
        )
    async with sm() as session:
        target = await workflows.get_workflow(
            session, tenant_id=parent.tenant_id, workflow_id=workflow_id
        )
        number = version or (target.live_version if target is not None else None)
        called = (
            await workflows.get_version(
                session, tenant_id=parent.tenant_id, workflow_id=workflow_id, number=number
            )
            if target is not None and number is not None
            else None
        )
    call = (
        next(
            (t for t in parse_spec(called.spec).triggers or [] if isinstance(t, CallTrigger)), None
        )
        if called
        else None
    )
    if called is None or call is None or target is None:
        return Refusal("not_callable", "That workflow is not published with a call trigger.")
    # The person the parent runs as must be allowed to run the child, which acts as its own
    # maker (a test's as its tester). Whoever started the parent started the child too.
    caller = parent.run_as_account_id
    async with sm() as session:
        allowed = caller is not None and await may_run(session, target, caller)
    if not allowed:
        return Refusal(
            "run_as_not_allowed", "The person this run runs as cannot run that workflow."
        )
    return await runs.start_run(
        sm,
        settings,
        tenant_id=parent.tenant_id,
        start=runs.Start(
            workflow_id=workflow_id,
            run_as_account_id=caller,
            triggered_by={"kind": "call", "run_id": str(parent.id), "depth": depth}
            | ({"account_id": str(parent.started_by)} if parent.started_by else {}),
            trigger_kind="call",
            trigger_key=call.id,
            inputs=inputs,
            mode=parent.mode,
            untrusted_inputs=parent.untrusted_inputs or called.maker_account_id != caller,
            parent_run_id=parent.id,
            parent_step_id=parent_step_id,
            version=number,
            budget_cap=cap,
        ),
        now=now,
    )
