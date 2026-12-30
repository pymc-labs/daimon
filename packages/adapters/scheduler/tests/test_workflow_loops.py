"""The workflow loops run a manual start to the end, through a fake agent executor."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from daimon.adapters.scheduler import main
from daimon.adapters.scheduler import workflows as loops_module
from daimon.adapters.scheduler.workflows import WorkflowEngine, loops, run_once
from daimon.adapters.scheduler.workflows.loops import polls_step, steps_step
from daimon.core.config import AnthropicSettings, DatabaseSettings, DiscordSettings, Settings
from daimon.core.lead_intake_execution import DECIDE_TOOL, READ_SOURCE_TOOL
from daimon.core.stores import tenants, workflow_runs, workflow_triggers, workflow_waits, workflows
from daimon.core.stores.workflow_run_events import list_events
from daimon.core.workflows import endings, engine, gate, polls, runs
from daimon.core.workflows.ledger import verify
from daimon.core.workflows.preflight import Refusal
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_account, make_tenant
from pydantic import BaseModel, JsonValue, PostgresDsn, SecretStr, ValidationError
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

NOW = datetime(2026, 11, 20, 12, tzinfo=UTC)
NODES: dict[str, Any] = {
    "a": {"kind": "agent", "instructions": "Count", "next": "b"},
    "b": {
        "kind": "branch",
        "cases": [{"when": "${{ steps.a.output.n > 1 }}", "to": "t"}],
        "else": "f",
    },
    "t": {"kind": "transform", "set": {"double": "${{ steps.a.output.n * 2 }}"}, "next": "f"},
    "f": {"kind": "finish", "output": "${{ has(steps.t) ? steps.t.output : {} }}"},
}


async def _started(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    *,
    nodes: dict[str, Any] | None = None,
) -> tuple[async_sessionmaker[AsyncSession], Settings, uuid.UUID]:
    tenant = await make_tenant(db_session)
    owner = await make_account(db_session, tenant=tenant)
    await tenants.set_funding_mode(db_session, tenant_id=tenant.id, funding_mode="operator_funded")
    spec = {"schema": "daimon.workflow/v1", "name": "T", "start": "a", "nodes": nodes or NODES}
    flow = await workflows.create_workflow(
        db_session, tenant_id=tenant.id, owner_account_id=owner.id, name="T", spec=spec
    )
    await workflows.publish_version(
        db_session,
        tenant_id=tenant.id,
        workflow_id=flow.id,
        spec=spec,
        spec_hash="h",
        source="web",
        published_by=owner.id,
    )
    await db_session.commit()
    sm = async_sessionmaker(bind=db_committing_engine, expire_on_commit=False)
    settings = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "anthropic": AnthropicSettings(api_key=SecretStr("test")),
            "discord": DiscordSettings(bot_token=SecretStr("test")),
            "features": {"workflows": "on"},
        }
    )
    start = runs.Start(flow.id, triggered_by={"kind": "person"}, run_as_account_id=owner.id)
    run = await runs.start_run(sm, settings, tenant_id=tenant.id, start=start, now=NOW)
    assert not isinstance(run, Refusal), f"the run starts: {run}"
    return sm, settings, run.id


@pytest.mark.parametrize(
    ("entry", "failure_at", "outermost", "framework_logger"),
    [
        ("worker task", 2, "WorkflowEngine.spawn task", "workflows.item.failed"),
        ("continued callback", 1, "WorkflowEngine.spawn done callback", "workflows.step.crashed"),
    ],
)
async def test_a_deciding_worker_error_stays_marked_through_its_task_boundary(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    capsys: pytest.CaptureFixture[str],
    entry: str,
    failure_at: int,
    outermost: str,
    framework_logger: str,
) -> None:
    """Entry: deciding worker; outer frame: spawn task or continuation callback;
    escaping logger: endings.contained or the scheduler's crash logger.
    """
    import sentry_sdk
    import structlog
    from daimon.core.logging_setup import clear_process_state, configure_logging
    from daimon.testing.sentry_capture import capture_sentry

    marker = "PRIVATE_MAIL_MARKER_38af4"
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "Decide this mail",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
        }
    }
    sm, settings, run_id = await _started(db_session, db_committing_engine, nodes=nodes)
    async with sm() as session:
        [step] = await workflow_runs.list_steps(session, run_id)
    claimed = await runs.claim(sm, step_id=step.id, owner="w1", lease=timedelta(minutes=1), now=NOW)
    assert claimed is not None and claimed.content_free
    ticks = 0

    def clock() -> datetime:
        nonlocal ticks
        ticks += 1
        if ticks == failure_at:
            raise RuntimeError(f"worker quoted {marker}")
        return NOW

    worker = WorkflowEngine(sm, settings, {}, owner="w1", clock=clock)
    configure_logging("INFO", process="test")
    try:
        with capture_sentry() as transport:
            worker.spawn(claimed)
            await worker.drain()
            sentry_sdk.flush()
    finally:
        structlog.reset_defaults()
        clear_process_state()
    rendered = capsys.readouterr().out
    assert framework_logger in rendered
    assert marker not in rendered, f"{entry} escaped {outermost}"
    assert any(
        isinstance(payload, dict)
        and any(
            value.get("type") == "RuntimeError"
            for value in (payload.get("exception") or {}).get("values", [])
        )
        for payload in transport.payloads
    ), "the worker's escaping error must reach the error reporter"
    assert marker not in transport.rendered()


async def test_a_manual_run_finishes_through_the_loops(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    sm, settings, run_id = await _started(db_session, db_committing_engine)

    async def agent(work: runs.StepWork) -> engine.Outcome:
        return engine.Succeeded({"n": 3})

    await run_once(WorkflowEngine(sm, settings, {"agent": agent}, owner="w1", clock=lambda: NOW))

    async with sm() as session:
        done = await workflow_runs.get_run(session, run_id)
        steps = await workflow_runs.list_steps(session, run_id)
        events = await list_events(session, run_id)
    assert done is not None and (done.status, done.outcome) == ("succeeded", "completed"), done
    assert {s.node_id: s.output for s in steps}["f"] == {"double": 6}, "Finish renders its output"
    checked = verify(run_id, events)
    assert checked.ok and checked.head == done.head_hash, f"the ledger verifies: {checked}"


async def test_the_loops_stop_runs_without_spending_while_workflows_are_off(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
) -> None:
    sm, settings, run_id = await _started(db_session, db_committing_engine)
    off = settings.model_copy(update={"features": {"workflows": "off"}})
    called: list[runs.StepWork] = []

    async def agent(work: runs.StepWork) -> engine.Outcome:
        called.append(work)
        return engine.Succeeded({"n": 3})

    await run_once(WorkflowEngine(sm, off, {"agent": agent}, owner="w1", clock=lambda: NOW))
    async with sm() as session:
        held = await workflow_runs.get_run(session, run_id)
    assert not called, "no step spends while workflows are off"
    assert held is not None and held.status == "failed", held
    assert held.failure_message == gate.OFF, "the run says why it stopped"


class _Rows:
    """A poll client answering one row, then two; or crashing."""

    def __init__(self, *, crash: bool = False) -> None:
        self.crash, self.calls = crash, 0

    async def read(
        self,
        tenant_id: uuid.UUID,
        agent: str,
        tool: str,
        args: dict[str, JsonValue],
        /,
        **who: object,
    ) -> polls.Polled:
        self.calls += 1
        if self.crash:
            raise RuntimeError("boom")
        rows: list[JsonValue] = [{"id": "a"}]
        if self.calls > 1:
            rows.append({"id": "b"})
        return polls.Polled({"results": rows}, "d1")


async def _polling(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
) -> tuple[async_sessionmaker[AsyncSession], Settings, uuid.UUID]:
    sm, settings, run_id = await _started(
        db_session, db_committing_engine
    )  # a manual run to finish beside the polls
    tenant = await make_tenant(db_session)
    owner = await make_account(db_session, tenant=tenant)
    await tenants.set_funding_mode(db_session, tenant_id=tenant.id, funding_mode="operator_funded")
    poll = {
        "id": "rows", "kind": "poll", "agent": "marketing", "tool": "notes/list_rows",
        "every": "5m", "items": ".results", "key": ".id", "inputs": {"n": 3},
    }  # fmt: skip
    nodes = {"f": {"kind": "finish", "output": "${{ inputs.n }}"}}
    spec = {
        "schema": "daimon.workflow/v1",
        "name": "P",
        "start": "f",
        "nodes": nodes,
        "triggers": [poll],
    }
    flow = await workflows.create_workflow(
        db_session, tenant_id=tenant.id, owner_account_id=owner.id, name="P", spec=spec
    )
    await workflows.publish_version(
        db_session, tenant_id=tenant.id, workflow_id=flow.id, spec=spec, spec_hash="h",
        source="web", published_by=owner.id, now=NOW,
    )  # fmt: skip
    await db_session.commit()
    on = settings.model_copy(update={"features": {"workflows": "on", "workflow_polls": "on"}})
    return sm, on, run_id


async def test_the_polls_loop_starts_a_run_for_a_new_row(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    sm, settings, _ = await _polling(db_session, db_committing_engine)
    client, now = _Rows(), [NOW]
    engine_ = WorkflowEngine(sm, settings, {}, owner="w1", clock=lambda: now[0], poll_client=client)
    await run_once(engine_)  # the baseline
    now[0] = NOW + timedelta(minutes=6)
    await run_once(engine_)
    await run_once(engine_)  # the starts loop takes the recorded event
    async with sm() as session:
        found = (
            await session.execute(
                text("SELECT count(*) FROM workflow_runs WHERE trigger_kind = 'poll'")
            )
        ).scalar_one()
    assert client.calls == 2 and found == 1, "one new row starts one run, through start_run"


async def test_a_crashing_poll_does_not_stop_the_other_loops(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    sm, settings, run_id = await _polling(db_session, db_committing_engine)

    async def agent(work: runs.StepWork) -> engine.Outcome:
        return engine.Succeeded({"n": 3})

    client = _Rows(crash=True)
    loops = WorkflowEngine(
        sm, settings, {"agent": agent}, owner="w1", clock=lambda: NOW, poll_client=client
    )
    await polls_step(loops)  # crashes inside its step boundary
    await run_once(loops)
    async with sm() as session:
        steps = {s.node_id: s.status for s in await workflow_runs.list_steps(session, run_id)}
    assert client.calls == 1, "the bad poll ran"
    assert steps["a"] == "succeeded", "the loops went on past it"


async def test_a_run_whose_spec_no_longer_reads_is_left_and_the_others_go_on(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
) -> None:
    """A version published by a later release (a field this server does not know) leaves its
    run for a scheduler that reads it; the loops go on and finish the other runs."""
    sm, settings, broken = await _started(db_session, db_committing_engine)
    _, _, healthy = await _started(db_session, db_committing_engine)
    await db_session.execute(
        text(
            "UPDATE workflow_versions SET spec = (spec::jsonb || '{\"later\": true}')::json"
            " WHERE workflow_id = (SELECT workflow_id FROM workflow_runs WHERE id = :run)"
        ),
        {"run": broken},
    )
    await db_session.commit()

    async def agent(work: runs.StepWork) -> engine.Outcome:
        return engine.Succeeded({"n": 3})

    await run_once(WorkflowEngine(sm, settings, {"agent": agent}, owner="w1", clock=lambda: NOW))
    async with sm() as session:
        failed = await workflow_runs.get_run(session, broken)
        done = await workflow_runs.get_run(session, healthy)
    assert failed is not None and failed.status == "running", "the run is not failed for it"
    assert done is not None and done.status == "succeeded", "the other run finished"


@pytest.mark.parametrize("error", [RuntimeError("executor bug"), LookupError("gone")])
async def test_a_run_whose_item_raises_fails_alone_and_closes_its_asks(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    error: Exception,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An error Daimon cannot get past fails that run (`engine_error`), closes its asks and
    leaves its ledger intact; a healthy run in the same tick still finishes."""
    sm, settings, broken = await _started(db_session, db_committing_engine)
    _, _, healthy = await _started(db_session, db_committing_engine)
    async with sm.begin() as session:
        step = (await workflow_runs.list_steps(session, broken))[0]
        wait = await workflow_runs.open_wait(
            session,
            tenant_id=step.tenant_id,
            run_id=broken,
            step_id=step.id,
            kind="approval",
            expires_at=NOW + timedelta(days=1),
            remind_at=None,
            now=NOW,
            addressees=["owner"],
        )

    claim = runs.claim

    async def claim_or_raise(*args: Any, step_id: uuid.UUID, **kwargs: Any) -> runs.Claimed | None:
        if step_id == step.id:  # outside the executor, whose own errors fail only its step
            raise error
        return await claim(*args, step_id=step_id, **kwargs)

    async def agent(work: runs.StepWork) -> engine.Outcome:
        return engine.Succeeded({"n": 3})

    monkeypatch.setattr(runs, "claim", claim_or_raise)
    await run_once(WorkflowEngine(sm, settings, {"agent": agent}, owner="w1", clock=lambda: NOW))
    async with sm() as session:
        failed = await workflow_runs.get_run(session, broken)
        done = await workflow_runs.get_run(session, healthy)
        steps = await workflow_runs.list_steps(session, broken)
        events = await list_events(session, broken)
        asked = await workflow_waits.waits_by_id(session, [wait.id])
    assert failed is not None and failed.status == "failed", failed
    assert failed.failure_reason == "engine_error", "the run says why it stopped"
    assert asked[wait.id].status == "cancelled", "its ask is closed"
    assert all(s.status == "cancelled" for s in steps), "its steps end with it"
    assert verify(broken, events).ok, "its ledger still verifies"
    assert done is not None and done.status == "succeeded", "the other run finished"


async def test_a_workspace_at_its_cap_does_not_hold_up_another_workspaces_steps(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
) -> None:
    """Workspace A has an agent step running at its cap and an older backlog than the
    steps loop reads at once; workspace B's later step is still claimed."""
    sm, settings, first = await _started(db_session, db_committing_engine)
    async with sm() as session:
        run = await workflow_runs.get_run(session, first)
    assert run is not None
    start = runs.Start(
        run.workflow_id, triggered_by={"kind": "person"}, run_as_account_id=run.run_as_account_id
    )
    for _ in range(4):
        more = await runs.start_run(sm, settings, tenant_id=run.tenant_id, start=start, now=NOW)
        assert not isinstance(more, Refusal), more
    later = NOW + timedelta(seconds=1)
    _, _, other = await _started(db_session, db_committing_engine)
    async with sm.begin() as session:
        await session.execute(
            text("UPDATE workflow_steps SET ready_at = :at WHERE run_id = :run"),
            {"at": later, "run": other},
        )
    caps = settings.workflows.model_copy(
        update={"max_concurrent_steps": 2, "per_tenant_agent_steps": 1}
    )
    capped = settings.model_copy(update={"workflows": caps})
    async with sm() as session:
        step = (await workflow_runs.list_steps(session, first))[0]
    held = await runs.claim(sm, step_id=step.id, owner="w0", lease=timedelta(minutes=5), now=NOW)
    assert held is not None, "workspace A is at its cap"
    seen: list[uuid.UUID] = []

    async def agent(work: runs.StepWork) -> engine.Outcome:
        seen.append(work.run.id)
        return engine.Succeeded({"n": 3})

    loops = WorkflowEngine(sm, capped, {"agent": agent}, owner="w1", clock=lambda: later)
    await steps_step(loops)
    await loops.drain()
    assert seen == [other], f"workspace B's step runs past A's backlog: {seen}"


async def test_a_wake_that_arrives_during_a_step_is_kept_for_the_next_round(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first starts round waits on a workflow row lock; a second event and its NOTIFY
    land meanwhile. With every timer set far out, only the kept wake starts the second run."""
    sm, settings, _ = await _started(db_session, db_committing_engine)
    tenant = await make_tenant(db_session)
    owner = await make_account(db_session, tenant=tenant)
    await tenants.set_funding_mode(db_session, tenant_id=tenant.id, funding_mode="operator_funded")
    spec = {
        "schema": "daimon.workflow/v1",
        "name": "H",
        "start": "f",
        "nodes": {"f": {"kind": "finish", "output": "done"}},
        "triggers": [{"id": "hook", "kind": "webhook", "verify": "bearer"}],
    }
    flow = await workflows.create_workflow(
        db_session, tenant_id=tenant.id, owner_account_id=owner.id, name="H", spec=spec
    )
    await workflows.publish_version(
        db_session, tenant_id=tenant.id, workflow_id=flow.id, spec=spec, spec_hash="h",
        source="web", published_by=owner.id, now=NOW,
    )  # fmt: skip
    await db_session.commit()
    async with sm() as session:
        trigger = await workflow_triggers.find_trigger(
            session, tenant_id=tenant.id, workflow_id=flow.id, key="hook"
        )
    assert trigger is not None, "publishing made the trigger"

    async def record() -> None:
        async with sm.begin() as session:
            await workflow_triggers.record_event(
                session, trigger=trigger, status="accepted", received_at=NOW, verified=True,
                inputs={},
            )  # fmt: skip

    async def runs_started() -> int:
        async with sm() as session:
            return (
                await session.scalar(
                    text("SELECT count(*) FROM workflow_runs WHERE trigger_kind = 'webhook'")
                )
                or 0
            )

    monkeypatch.setattr(loops, "INTERVALS_S", {name: 3600.0 for name in loops.INTERVALS_S})
    await record()
    stop = asyncio.Event()
    looping = WorkflowEngine(sm, settings, {}, owner="w1", clock=lambda: NOW)
    task: asyncio.Task[None] | None = None
    try:
        async with sm.begin() as holder:
            await workflows.get_workflow(
                holder, tenant_id=tenant.id, workflow_id=flow.id, lock=True
            )
            holder_pid = await holder.scalar(text("SELECT pg_backend_pid()"))
            task = asyncio.create_task(
                loops.run_loops(looping, stop_event=stop, db=db_committing_engine)
            )

            async def waiting() -> bool:
                async with sm() as session:  # a new transaction, so a new backend shows
                    return bool(
                        await session.scalar(
                            text(
                                "SELECT count(*) FROM pg_stat_activity"
                                " WHERE :pid = ANY(pg_blocking_pids(pid))"
                            ),
                            {"pid": holder_pid},
                        )
                    )

            assert await eventually(waiting), "the first round holds its event and waits"
            await record()

            async def woken() -> bool:
                async with sm.begin() as session:  # until the listener is on the channel
                    await session.execute(select(func.pg_notify(runs.START_CHANNEL, "message")))
                return looping.wake["starts"].is_set()

            assert await eventually(woken), "the NOTIFY reaches the starts loop mid-step"

        async def both() -> bool:
            return await runs_started() == 2

        assert await eventually(both), "the second event starts a run without another timer"
    finally:
        stop.set()
        if task is not None:
            await task


async def test_workflow_loops_when_they_end_on_an_error_then_start_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    starts: list[int] = []
    stop = asyncio.Event()

    async def run_loops(*_a: object, **_kw: object) -> None:
        starts.append(1)
        if len(starts) == 1:
            raise RuntimeError("an unlisted error")
        stop.set()

    monkeypatch.setattr(loops_module, "run_loops", run_loops)
    monkeypatch.setattr(main, "_WORKFLOW_RESTART_S", 0.01)

    await main._workflow_loops(  # pyright: ignore[reportPrivateUsage]
        cast(Any, None), stop_event=stop, db=cast(Any, None)
    )

    assert len(starts) == 2, "the loops came back after the error"


async def test_contained_when_a_spec_cannot_be_read_then_the_run_is_left_for_a_later_tick() -> None:
    class Spec(BaseModel):
        name: str

    with pytest.raises(ValidationError) as unreadable:
        Spec.model_validate({})

    async with endings.contained(cast(Any, None), now=NOW, run_id=uuid.uuid4()):
        raise unreadable.value  # a failed run would open a session on the missing sessionmaker
