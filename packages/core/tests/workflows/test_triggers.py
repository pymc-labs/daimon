"""Triggers against the database: schedule slots, event triggers and concurrency."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core._models import (
    Tenant,
    Workflow,
    WorkflowDelivery,
    WorkflowRun,
    WorkflowTrigger,
    WorkflowTriggerEvent,
    WorkflowVersion,
)
from daimon.core.stores import workflow_triggers, workflows
from daimon.core.workflows import runs, triggers
from daimon.core.workflows.place import notify_builtins_revoked
from daimon.core.workflows.preflight import Refusal
from daimon.core.workflows.spec import parse_spec
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .test_runs import INLINE, make_settings

NOW = datetime(2026, 11, 20, 12, tzinfo=UTC)
HOURLY = {"id": "hourly", "kind": "schedule", "cron": "0 * * * *", "with": {"n": 3}}


async def _publish(
    db: AsyncSession, tenant_id: uuid.UUID, owner: uuid.UUID, **spec: Any
) -> uuid.UUID:
    full = {"schema": "daimon.workflow/v1", "name": "T", "start": "b", "nodes": INLINE, **spec}
    flow = await workflows.create_workflow(
        db, tenant_id=tenant_id, owner_account_id=owner, name="T", spec=full
    )
    await workflows.publish_version(
        db,
        tenant_id=tenant_id,
        workflow_id=flow.id,
        spec=full,
        spec_hash="h",
        source="web",
        published_by=owner,
        now=NOW,
    )
    return flow.id


async def _workspace(db: AsyncSession) -> tuple[uuid.UUID, uuid.UUID]:
    tenant = await make_tenant(db)
    owner = await make_account(db, tenant=tenant)
    await db.execute(
        update(Tenant).where(Tenant.id == tenant.id).values(funding_mode="operator_funded")
    )
    return tenant.id, owner.id


async def test_a_schedule_fires_its_slot_once_and_starts_a_run(db_session: AsyncSession) -> None:
    tenant_id, owner = await _workspace(db_session)
    flow = await _publish(db_session, tenant_id, owner, triggers=[HOURLY])
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    slot = NOW + timedelta(hours=1)
    async with sm() as s:
        assert await workflow_triggers.next_fires(s, workflow_ids=[flow]) == {flow: slot}, "seeded"
    assert await triggers.fire_schedules(sm, now=slot - timedelta(seconds=1)) == 0, "not yet"
    assert await triggers.fire_schedules(sm, now=slot + timedelta(seconds=5)) == 1, "the slot"
    assert await triggers.fire_schedules(sm, now=slot + timedelta(seconds=9)) == 0, "only once"
    started = await triggers.start_from_events(sm, make_settings(), now=slot)
    run = await db_session.scalar(select(WorkflowRun).where(WorkflowRun.workflow_id == flow))
    assert started == 1 and run is not None and run.inputs == {"n": 3}, "`with` are the inputs"
    assert run.trigger_kind == "schedule" and run.mode == "live", run.trigger_kind
    trigger = await db_session.scalar(select(WorkflowTrigger))
    assert trigger is not None and trigger.last_fired_slot == slot, "the slot is recorded"
    assert trigger.next_fire_at == slot + timedelta(hours=1), "the next slot follows"


async def test_a_schedule_is_skipped_while_its_workflow_needs_an_owner(
    db_session: AsyncSession,
) -> None:
    tenant_id, owner = await _workspace(db_session)
    flow = await _publish(db_session, tenant_id, owner, triggers=[HOURLY])
    await db_session.execute(
        update(Workflow).where(Workflow.id == flow).values(status="needs_owner")
    )
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    assert await triggers.fire_schedules(sm, now=NOW + timedelta(hours=1, seconds=5)) == 0


async def test_a_missed_slot_is_skipped_unless_catch_up_runs_once(
    db_session: AsyncSession,
) -> None:
    tenant_id, owner = await _workspace(db_session)
    await _publish(db_session, tenant_id, owner, triggers=[HOURLY])
    await _publish(db_session, tenant_id, owner, triggers=[{**HOURLY, "catch_up": "run-once"}])
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    late = NOW + timedelta(hours=3, minutes=30)
    assert await triggers.fire_schedules(sm, now=late) == 1, "only the catch-up trigger fires"
    assert await triggers.fire_schedules(sm, now=late + timedelta(minutes=1)) == 0, "once"
    slots = set(await db_session.scalars(select(WorkflowTrigger.next_fire_at)))
    assert slots == {NOW + timedelta(hours=4)}, "both move past the gap"


async def test_a_republished_schedule_keeps_its_slot_and_a_dropped_one_stops(
    db_session: AsyncSession,
) -> None:
    tenant_id, owner = await _workspace(db_session)
    flow = await _publish(db_session, tenant_id, owner, triggers=[HOURLY])
    full = {"schema": "daimon.workflow/v1", "name": "T", "start": "b", "nodes": INLINE}
    later = NOW + timedelta(minutes=30)
    slot: datetime | None = None
    for spec in ({**full, "triggers": [HOURLY]}, full):
        await workflows.publish_version(
            db_session,
            tenant_id=tenant_id,
            workflow_id=flow,
            spec=spec,
            spec_hash="h",
            source="web",
            published_by=owner,
            now=later,
        )
        slot = await db_session.scalar(select(WorkflowTrigger.next_fire_at))
        if "triggers" in spec:
            assert slot == NOW + timedelta(hours=1), "the same cron keeps its slot"
    assert slot is None, "a dropped schedule stops"


async def test_a_one_time_schedule_fires_once_even_late_and_stays_fired(
    db_session: AsyncSession,
) -> None:
    tenant_id, owner = await _workspace(db_session)
    at = NOW + timedelta(hours=2)
    once = {"id": "once", "kind": "schedule", "at": at.isoformat()}
    flow = await _publish(db_session, tenant_id, owner, triggers=[once])
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    async with sm() as s:
        assert await workflow_triggers.next_fires(s, workflow_ids=[flow]) == {flow: at}, "seeded"
    assert await triggers.fire_schedules(sm, now=at - timedelta(seconds=1)) == 0, "not yet"
    late = at + timedelta(days=3)
    assert await triggers.fire_schedules(sm, now=late) == 1, "late, but still once"
    assert await triggers.fire_schedules(sm, now=late + timedelta(minutes=1)) == 0, "only once"
    trigger = await db_session.scalar(select(WorkflowTrigger))
    assert trigger is not None and trigger.next_fire_at is None, "the trigger is done"
    assert trigger.last_fired_slot == at, "the slot is the time asked for"
    full = {"schema": "daimon.workflow/v1", "name": "T", "start": "b", "nodes": INLINE}
    await workflows.publish_version(  # a restart or republish does not arm it again
        db_session,
        tenant_id=tenant_id,
        workflow_id=flow,
        spec={**full, "triggers": [once]},
        spec_hash="h",
        source="web",
        published_by=owner,
        now=late + timedelta(hours=1),
    )
    assert await db_session.scalar(select(WorkflowTrigger.next_fire_at)) is None, "stays fired"


async def test_an_every_other_week_schedule_fires_in_its_weeks_only(
    db_session: AsyncSession,
) -> None:
    tenant_id, owner = await _workspace(db_session)
    biweekly = {
        "id": "weekly",
        "kind": "schedule",
        "cron": "0 9 * * 1",
        "every_weeks": 2,
        "anchor": "2026-11-16",
    }
    flow = await _publish(db_session, tenant_id, owner, triggers=[biweekly])
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    slot = datetime(2026, 11, 30, 9, tzinfo=UTC)
    async with sm() as s:
        assert await workflow_triggers.next_fires(s, workflow_ids=[flow]) == {flow: slot}, (
            "Monday the 23rd is the off week"
        )
    assert await triggers.fire_schedules(sm, now=slot + timedelta(seconds=5)) == 1, "the slot"
    trigger = await db_session.scalar(select(WorkflowTrigger))
    assert trigger is not None and trigger.next_fire_at == datetime(2026, 12, 14, 9, tzinfo=UTC), (
        "two weeks later, none lost and none twice"
    )


async def test_a_finished_run_starts_the_workflow_listening_for_it(
    db_session: AsyncSession,
) -> None:
    tenant_id, owner = await _workspace(db_session)
    source = await _publish(db_session, tenant_id, owner)
    event = {
        "id": "after",
        "kind": "event",
        "source": f"workflow:{source}",
        "match": "event.run.status == 'succeeded'",
        "inputs": {"n": "${{ event.run.output.double }}"},
    }
    listener = await _publish(db_session, tenant_id, owner, triggers=[event])
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    settings = make_settings()
    start = runs.Start(
        source, triggered_by={"kind": "person"}, run_as_account_id=owner, inputs={"n": 2}
    )
    first = await runs.start_run(sm, settings, tenant_id=tenant_id, start=start, now=NOW)
    assert not isinstance(first, Refusal) and first.status == "succeeded", first
    assert await triggers.start_from_events(sm, settings, now=NOW) == 1, "the event starts one"
    run = await db_session.scalar(select(WorkflowRun).where(WorkflowRun.workflow_id == listener))
    assert run is not None and run.inputs == {"n": 4}, "the mapping reads the finished run"
    assert run.untrusted_inputs and run.triggered_by["depth"] == 1, run.triggered_by
    status = await db_session.scalar(select(WorkflowTriggerEvent.status))
    assert status == "started", status


async def test_skip_refuses_a_second_run_with_the_same_key(db_session: AsyncSession) -> None:
    tenant_id, owner = await _workspace(db_session)
    agent = {
        "a": {"kind": "agent", "instructions": "Do it", "next": "f"},
        "f": {"kind": "finish"},
    }
    full = {
        "schema": "daimon.workflow/v1",
        "name": "T",
        "start": "a",
        "nodes": agent,
        "concurrency": {"key": "${{ inputs.who }}", "on_conflict": "skip"},
    }
    flow = await workflows.create_workflow(
        db_session, tenant_id=tenant_id, owner_account_id=owner, name="T", spec=full
    )
    await workflows.publish_version(
        db_session,
        tenant_id=tenant_id,
        workflow_id=flow.id,
        spec=full,
        spec_hash="h",
        source="web",
        published_by=owner,
        now=NOW,
    )
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)

    async def start(who: str) -> object:
        go = runs.Start(
            flow.id, triggered_by={"kind": "person"}, run_as_account_id=owner, inputs={"who": who}
        )
        return await runs.start_run(sm, make_settings(), tenant_id=tenant_id, start=go, now=NOW)

    assert not isinstance(await start("ann"), Refusal), "the first runs"
    again = await start("ann")
    assert isinstance(again, Refusal) and again.reason == "skipped", again
    assert not isinstance(await start("bob"), Refusal), "another key runs"


async def _webhook_event(
    db: AsyncSession, tenant_id: uuid.UUID, flow: uuid.UUID, inputs: dict[str, Any], at: datetime
) -> None:
    trigger = await workflow_triggers.find_trigger(
        db, tenant_id=tenant_id, workflow_id=flow, key="hook"
    )
    assert trigger is not None, "publishing made the trigger"
    await workflow_triggers.record_event(
        db, trigger=trigger, status="accepted", received_at=at, verified=True, inputs=inputs
    )


async def test_an_event_that_cannot_start_is_rejected_and_the_batch_goes_on(
    db_session: AsyncSession,
) -> None:
    """A payload too deep for the concurrency key and a version that no longer parses each
    fail their own event; the batch's other event still starts, and the loop lives."""
    tenant_id, owner = await _workspace(db_session)
    hook = {"id": "hook", "kind": "webhook", "verify": "bearer"}
    keyed = await _publish(
        db_session, tenant_id, owner, triggers=[hook], concurrency={"key": "${{ inputs.n }}"}
    )
    broken = await _publish(db_session, tenant_id, owner, triggers=[hook])
    deep: dict[str, Any] = {"n": 1}
    for _ in range(3000):
        deep = {"n": deep}
    await _webhook_event(db_session, tenant_id, keyed, deep, NOW)
    await _webhook_event(db_session, tenant_id, broken, {"n": 1}, NOW + timedelta(seconds=1))
    await _webhook_event(db_session, tenant_id, keyed, {"n": 2}, NOW + timedelta(seconds=2))
    await db_session.execute(
        update(WorkflowVersion)
        .where(WorkflowVersion.workflow_id == broken)
        .values(spec={"schema": "daimon.workflow/v1"})
    )
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)

    assert await triggers.start_from_events(sm, make_settings(), now=NOW) == 1, "one starts"
    marks = (
        await db_session.execute(
            select(WorkflowTriggerEvent.status, WorkflowTriggerEvent.reason).order_by(
                WorkflowTriggerEvent.received_at
            )
        )
    ).all()
    assert [tuple(m) for m in marks] == [
        ("rejected", "invalid_inputs"),
        ("rejected", "failed"),
        ("started", None),
    ], marks


async def test_an_event_whose_mark_was_lost_is_not_started_twice(db_session: AsyncSession) -> None:
    """A crash after the run starts but before its event is marked leaves the event accepted;
    the next tick marks it with the run it already started."""
    tenant_id, owner = await _workspace(db_session)
    hook = {"id": "hook", "kind": "webhook", "verify": "bearer"}
    flow = await _publish(db_session, tenant_id, owner, triggers=[hook])
    await _webhook_event(db_session, tenant_id, flow, {}, NOW)
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    assert await triggers.start_from_events(sm, make_settings(), now=NOW) == 1, "it starts"
    await db_session.execute(update(WorkflowTriggerEvent).values(status="accepted", run_id=None))
    await db_session.commit()

    assert await triggers.start_from_events(sm, make_settings(), now=NOW) == 0, "no new run"
    runs = (await db_session.scalars(select(WorkflowRun.id))).all()
    event = (await db_session.scalars(select(WorkflowTriggerEvent))).one()
    assert len(runs) == 1, f"one run for one event: {runs}"
    assert (event.status, event.run_id) == ("started", runs[0]), "marked with its run"


async def test_a_refused_event_keeps_its_words_is_logged_and_tells_the_owner_once(
    db_session: AsyncSession,
) -> None:
    tenant_id, owner = await _workspace(db_session)
    hook = {"id": "hook", "kind": "webhook", "verify": "bearer"}
    flow = await _publish(
        db_session, tenant_id, owner, triggers=[hook], concurrency={"key": "${{ inputs.n }}"}
    )
    deep: dict[str, Any] = {"n": 1}
    for _ in range(3000):
        deep = {"n": deep}
    for second in range(2):
        await _webhook_event(db_session, tenant_id, flow, deep, NOW + timedelta(seconds=second))
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)

    with capture_logs() as logs:
        await triggers.start_from_events(sm, make_settings(), now=NOW)
    event = await db_session.scalar(select(WorkflowTriggerEvent).limit(1))
    assert event is not None and event.reason == "invalid_inputs", event
    assert event.message and "concurrency key" in event.message, "the words are kept"
    assert [e["reason"] for e in logs if e["event"] == "trigger.refused"] == ["invalid_inputs"] * 2
    async with sm() as session:
        again = await workflow_triggers.notice_sent_since(
            session,
            workflow_id=flow,
            topic="refused:invalid_inputs",
            since=NOW - timedelta(days=1),
        )
    assert again, "the owner was told"
    notices = await db_session.scalar(
        select(func.count()).select_from(WorkflowDelivery).where(WorkflowDelivery.kind == "notice")
    )
    assert notices == 1, "two refusals, one notice a day"


async def test_a_schedule_without_its_own_zone_reads_the_workflows(
    db_session: AsyncSession,
) -> None:
    tenant_id, owner = await _workspace(db_session)
    nine = {"id": "nine", "kind": "schedule", "cron": "0 9 * * *"}
    flow = await _publish(
        db_session, tenant_id, owner, triggers=[nine], timezone="America/New_York"
    )
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    async with sm() as s:
        slot = (await workflow_triggers.next_fires(s, workflow_ids=[flow]))[flow]
    assert slot == datetime(2026, 11, 20, 14, tzinfo=UTC), "9:00 in New York, not in UTC"


async def test_a_schedule_published_before_zones_adopts_the_workflows_at_fire_time(
    db_session: AsyncSession,
) -> None:
    tenant_id, owner = await _workspace(db_session)
    nine = {"id": "nine", "kind": "schedule", "cron": "0 9 * * *"}
    flow = await _publish(
        db_session, tenant_id, owner, triggers=[nine], timezone="America/New_York"
    )
    row = await db_session.scalar(select(WorkflowTrigger))
    assert row is not None, "publishing made the trigger"
    old = {k: v for k, v in row.config["spec"].items() if k != "timezone"}
    utc_nine = datetime(2026, 11, 21, 9, tzinfo=UTC)
    await db_session.execute(
        update(WorkflowTrigger)
        .where(WorkflowTrigger.id == row.id)
        .values(config={"spec": old}, next_fire_at=utc_nine)
    )
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    assert await triggers.fire_schedules(sm, now=NOW) == 0, "nothing is due"
    async with sm() as s:
        slot = (await workflow_triggers.next_fires(s, workflow_ids=[flow]))[flow]
    assert slot == datetime(2026, 11, 20, 14, tzinfo=UTC), "9:00 in New York, with no republish"


_AT = datetime(2026, 11, 20, tzinfo=UTC)
_NEW_YORK_DAILY = ("America/New_York", "0 9 * * *")
ADOPTIONS = [
    (
        "9:00 already fired today in UTC: the same local day does not fire again",
        (*_NEW_YORK_DAILY, _AT.replace(day=21, hour=9), _AT.replace(hour=9), _AT.replace(hour=12)),
        (0, _AT.replace(day=21, hour=14)),
    ),
    (
        "a slot due before the zone arrives fires once that local day, at the zone's 9:00",
        (*_NEW_YORK_DAILY, _AT.replace(hour=9), _AT.replace(day=19, hour=9), _AT.replace(hour=12)),
        (0, _AT.replace(hour=14)),
    ),
    (
        "a zone ahead of UTC: the due slot fires now, the next follows on the new grid",
        (
            "Asia/Tokyo",
            "0 9 * * *",
            _AT.replace(hour=9),
            _AT.replace(day=19, hour=9),
            _AT.replace(hour=9, second=20),
        ),
        (1, _AT.replace(day=21, hour=0)),
    ),
    (
        "a pending slot on a local day the new grid has already passed keeps its day",
        (
            "Asia/Tokyo",
            "0 9 * * *",
            _AT.replace(month=12, day=1, hour=9),
            _AT.replace(day=30, hour=9),
            _AT.replace(month=12, day=1, hour=5),
        ),
        (0, _AT.replace(month=12, day=1, hour=9)),
    ),
    (
        "an hourly cron the zone shares is left alone",
        (
            "America/New_York",
            "0 * * * *",
            _AT.replace(hour=13),
            _AT.replace(hour=12),
            _AT.replace(hour=12, second=30),
        ),
        (0, _AT.replace(hour=13)),
    ),
    (
        "a frequent cron in a half-hour zone restarts on the new grid",
        (
            "Asia/Kolkata",
            "0 * * * *",
            _AT.replace(hour=13),
            _AT.replace(hour=12),
            _AT.replace(hour=12, minute=10),
        ),
        (0, _AT.replace(hour=12, minute=30)),
    ),
]


@pytest.mark.parametrize("case", [c[1:] for c in ADOPTIONS], ids=[c[0] for c in ADOPTIONS])
async def test_a_schedule_adopting_the_workflows_zone_never_fires_a_day_twice_or_skips_it(
    db_session: AsyncSession, case: tuple[Any, ...]
) -> None:
    """Adoption moves the pending slot onto the zone's grid; `fire_schedules` then claims."""
    (zone, cron, pending, last, now), (fired, expected) = case
    tenant_id, owner = await _workspace(db_session)
    flow = await _publish(
        db_session,
        tenant_id,
        owner,
        triggers=[{"id": "t", "kind": "schedule", "cron": cron}],
        timezone=zone,
    )
    row = await db_session.scalar(select(WorkflowTrigger))
    assert row is not None, "publishing made the trigger"
    old = {k: v for k, v in row.config["spec"].items() if k != "timezone"}
    await db_session.execute(
        update(WorkflowTrigger)
        .where(WorkflowTrigger.id == row.id)
        .values(config={"spec": old}, next_fire_at=pending, last_fired_slot=last)
    )
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    with capture_logs() as logs:
        assert await triggers.fire_schedules(sm, now=now) == fired, "slots fired"
        assert await triggers.fire_schedules(sm, now=now) == 0, "adopted once"
    async with sm() as s:
        slot = (await workflow_triggers.next_fires(s, workflow_ids=[flow]))[flow]
    assert slot == expected, "the next slot is the zone's"
    adopted = [e for e in logs if e["event"] == "workflow_schedule.zone_adopted"]
    assert len(adopted) == 1 and adopted[0]["timezone"] == zone, "the adoption is logged once"
    notices = await db_session.scalars(
        select(WorkflowDelivery.payload["topic"].astext).where(WorkflowDelivery.kind == "notice")
    )
    assert list(notices) == ["zone_adopted:t"], "the owner is told once"


async def test_every_key_path_reads_the_same_start_context(db_session: AsyncSession) -> None:
    """A key reading `trigger` or `workflow` holds, offers and starts alike; and no path
    but `runs` computes a key itself."""
    tenant_id, owner = await _workspace(db_session)
    hook = {"id": "hook", "kind": "webhook", "verify": "bearer"}
    key = "${{ trigger.key }}-${{ workflow.name }}-${{ inputs.n }}"
    flow = await _publish(
        db_session,
        tenant_id,
        owner,
        triggers=[hook],
        concurrency={"key": key, "on_conflict": "debounce", "debounce": "1m"},
    )
    await _webhook_event(db_session, tenant_id, flow, {"n": 1}, NOW)
    await _webhook_event(db_session, tenant_id, flow, {"n": 1}, NOW + timedelta(seconds=1))
    await db_session.commit()
    sm = async_sessionmaker(bind=db_session.bind, expire_on_commit=False)
    later = NOW + timedelta(minutes=5)
    assert await triggers.start_from_events(sm, make_settings(), now=later) == 1, "one starts"
    marks = (
        await db_session.execute(
            select(WorkflowTriggerEvent.status, WorkflowTriggerEvent.reason).order_by(
                WorkflowTriggerEvent.received_at
            )
        )
    ).all()
    assert [tuple(m) for m in marks] == [("skipped", "superseded"), ("started", None)], marks
    run = await db_session.scalar(select(WorkflowRun).where(WorkflowRun.workflow_id == flow))
    assert run is not None and run.concurrency_key == "hook-T-1", run
    spec = parse_spec(
        {
            "schema": "daimon.workflow/v1",
            "name": "T",
            "start": "b",
            "nodes": INLINE,
            "concurrency": {"key": key},
        }
    )
    async with sm() as s:
        keyed = await runs.keyer(
            s,
            tenant_id=tenant_id,
            workflow_id=flow,
            spec=spec,
            trigger_kind="webhook",
            trigger_key="hook",
            now=later,
        )
    assert keyed({"n": 1}) == run.concurrency_key, "the held and offered key is the run's"
    package = Path(runs.__file__).parent
    others = [p.name for p in package.glob("*.py") if p.name != "runs.py"]
    assert not [n for n in others if "concurrency_key(" in (package / n).read_text()], others


def test_the_spend_cap_day_starts_at_midnight_in_the_workflows_zone() -> None:
    now = datetime(2026, 11, 20, 2, tzinfo=UTC)  # still the 19th in New York
    assert triggers._day_start(now, "America/New_York") == datetime(  # pyright: ignore[reportPrivateUsage]
        2026, 11, 19, 5, tzinfo=UTC
    )
    assert triggers._day_start(now, None) == datetime(2026, 11, 20, tzinfo=UTC)  # pyright: ignore[reportPrivateUsage]


async def test_the_spend_cap_notice_shows_the_cap_as_money(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    told: list[str] = []

    async def spent(*_: object, **__: object) -> Decimal:
        return Decimal(3)

    async def unsent(*_: object, **__: object) -> bool:
        return False

    async def notice(*_: object, text: str, **__: object) -> None:
        told.append(text)

    monkeypatch.setattr(workflow_triggers, "committed_spend", spent)
    monkeypatch.setattr(workflow_triggers, "notice_sent_since", unsent)
    monkeypatch.setattr(workflow_triggers, "add_owner_notice", notice)
    trigger = cast("Any", SimpleNamespace(trigger_key="hook", workflow_id=None, tenant_id=None))
    spec = cast("Any", SimpleNamespace(timezone=None))
    over = triggers._over_cap(cast("Any", None), trigger, {"spend_cap_usd": 2.5}, spec, NOW)  # pyright: ignore[reportPrivateUsage]
    assert await over, "spent past the cap"
    assert "its $2.50 daily limit" in told[0], told


async def test_a_step_that_loses_its_built_in_tools_tells_the_owner_once_a_day(
    db_session: AsyncSession,
) -> None:
    tenant_id, owner = await _workspace(db_session)
    flow = await _publish(db_session, tenant_id, owner)
    sent = [
        await notify_builtins_revoked(
            db_session,
            tenant_id=tenant_id,
            workflow_id=flow,
            step_name="Draft",
            node_id="draft",
            now=NOW + timedelta(hours=hours),
        )
        for hours in (0, 1)
    ]
    assert sent == [True, False], "one notice a day"
    payload = await db_session.scalar(
        select(WorkflowDelivery.payload).where(WorkflowDelivery.kind == "notice").limit(1)
    )
    text = str((payload or {}).get("text"))
    assert "Draft" in text and "Publish the workflow again" in text, text
