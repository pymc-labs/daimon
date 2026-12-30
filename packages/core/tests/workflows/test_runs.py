"""Runs against the database: start, the step seam, retries, recovery and the ledger."""

from __future__ import annotations

import uuid
from datetime import timedelta
from decimal import Decimal
from typing import Any

import pytest
from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from daimon.core import usage_recording
from daimon.core._models import (
    Account,
    SecurityAuditEvent,
    Tenant,
    UsageEvent,
    Workflow,
    WorkflowRun,
    WorkflowRunEvent,
    WorkflowStep,
    WorkflowVersion,
)
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.pricing import MODEL_PRICING
from daimon.core.stores import tenant_ledger, tenants, workflow_runs
from daimon.core.stores import workflows as workflows_store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.web_people import update_person
from daimon.core.stores.workflow_run_events import NewEvent, append_events, list_events
from daimon.core.workflows import engine, preflight, run_views, runs, service
from daimon.core.workflows.access import Who
from daimon.core.workflows.preflight import Refusal
from daimon.core.workflows.service import Env
from daimon.core.workflows.spec import parse_spec
from daimon.testing.factories import make_account, make_web_person
from daimon.testing.workflows import NOW, World, make_settings, make_world
from mux.contracts.config import BackendConfig
from mux.profiles import selectable_models
from mux.testing.drivers.anthropic.ma_models import ma_model_usage
from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

INLINE: dict[str, Any] = {
    "b": {"kind": "branch", "cases": [{"when": "${{ inputs.n > 1 }}", "to": "t"}], "else": "f"},
    "t": {"kind": "transform", "set": {"double": "${{ inputs.n * 2 }}"}, "next": "f"},
    "f": {"kind": "finish", "output": "${{ has(steps.t) ? steps.t.output : {} }}"},
}
AGENT: dict[str, Any] = {
    "a": {"kind": "agent", "instructions": "Do it", "next": "f"},
    "f": {"kind": "finish", "output": "${{ steps.a.output }}"},
}


async def test_every_live_run_acts_as_the_publisher_however_it_started(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, INLINE, "b")
    async with world.sm.begin() as s:
        tenant = await tenants.get_tenant(s, world.tenant_id)
        publisher = (await make_account(s, tenant=tenant)).id
        starter = (await make_account(s, tenant=tenant)).id
    await world.made_by(publisher)
    for kind in ("manual", "mention", "webhook", "schedule", "email", "call"):
        run = await world.run_by(starter, trigger_kind=kind, trigger_key=kind, inputs={"n": 3})
        assert run.run_as_account_id == publisher, f"{kind} acts as the publisher"
        assert run.started_by == starter, f"{kind} keeps who started it"
    test = await world.run(mode="test", inputs={"n": 3})
    assert test.run_as_account_id == world.owner, "a test run acts as its tester"


async def test_a_running_run_stops_at_its_next_step_once_its_publisher_left(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, AGENT, "a")
    async with world.sm.begin() as s:
        tenant = await tenants.get_tenant(s, world.tenant_id)
        assert tenant is not None
        editor = await make_account(s, tenant=tenant)
        person = await make_web_person(s, tenant=tenant, account=editor)
    await world.made_by(editor.id)
    going, stopped = await world.run(), await world.run()
    await world.execute(await world.claim(going.id, "a"), engine.Succeeded())
    assert (await world.steps(going.id))["a"].status == "succeeded", "an editor's version runs"
    claimed = await world.claim(stopped.id, "a")
    async with world.sm.begin() as s:
        await update_person(s, person_id=person.id, status="suspended")
    await world.execute(claimed, engine.Succeeded())
    step = (await world.steps(stopped.id))["a"]
    assert step.status == "failed" and "not on the team" in str(step.error_message), step


async def test_a_manual_run_goes_through_branch_transform_finish(db_session: AsyncSession) -> None:
    world = await make_world(db_session, INLINE, "b")
    run = await world.run(inputs={"n": 3})
    assert (run.status, run.outcome) == ("succeeded", "completed"), f"inline nodes finish: {run}"
    steps = await world.steps(run.id)
    assert steps["f"].output == {"double": 6}, "Finish renders its output"
    types = await world.verified(run.id)
    assert (
        types[:3] == ["run.queued", "run.started", "step.ready"] and types[-1] == "run.succeeded"
    ), types
    audit = await db_session.scalar(
        select(SecurityAuditEvent.reason).where(SecurityAuditEvent.tool_name == "workflow_run")
    )
    assert audit is not None and str(run.head_hash) in audit, (
        "the finished head reaches the audit log"
    )


async def test_specs_keep_their_key_order_and_ledger_rows_read_in_words(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, INLINE, "b")
    run = await world.run(inputs={"n": 3})
    async with world.sm() as s:
        version = await workflows_store.get_version(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, number=1
        )
        rows = await run_views.event_views(s, run)
    assert version is not None and list(version.spec["nodes"]) == ["b", "t", "f"], (
        "the stored spec keeps the author's node order"
    )
    details = {e.type: e.detail for e in rows}
    assert (details["run.queued"], details["run.started"]) == ("Started by hand", "Version 1"), (
        details
    )


async def test_a_step_given_all_untrusted_inputs_marks_each_field(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "a": {"kind": "agent", "instructions": "Read", "inputs": {"lead": "${{ inputs }}"}},
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run(inputs={"name": "Ana", "email": "a@b.co"}, untrusted_inputs=True)
    await world.claim(run.id, "a")
    async with world.sm() as s:
        shown = await run_views.step_detail(s, run, "a", None, now=NOW)
    assert shown is not None and shown.untrusted == ["input.lead.name", "input.lead.email"]


async def test_the_latest_plan_note_is_the_step_checklist(db_session: AsyncSession) -> None:
    world = await make_world(db_session, {"a": {"kind": "agent", "instructions": "Do"}}, "a")
    run = await world.run()
    step = (await world.claim(run.id, "a")).step
    async with world.sm.begin() as s:
        for text in ("[>] Read", "Halfway", "[x] Read\n[>] Write"):
            await workflow_runs.add_activity(
                s, tenant_id=world.tenant_id, step_id=step.id, kind="note", text=text, now=NOW
            )
        shown = await run_views.step_detail(s, run, "a", None, now=NOW)
    assert shown is not None and shown.plan == [
        {"text": "Read", "status": "done"},
        {"text": "Write", "status": "active"},
    ]
    assert [a.text for a in shown.activity] == ["Halfway"], "plans leave the activity lines"


async def test_preflight_refuses_before_anything_is_created(db_session: AsyncSession) -> None:
    world = await make_world(db_session, INLINE, "b")
    world.settings = world.settings.model_copy(update={"features": {"workflows": "off"}})
    refused = await runs.start_run(
        world.sm, world.settings, tenant_id=world.tenant_id, start=world.start(), now=NOW
    )
    assert isinstance(refused, Refusal) and refused.reason == "workflows_off", (
        f"feature off: {refused}"
    )
    assert await db_session.scalar(select(WorkflowRun.id)) is None, "a refusal creates no run"
    async with world.sm.begin() as s:
        await s.execute(update(WorkflowVersion).values(maker_account_id=None))
    bad = await runs.start_run(
        world.sm, make_settings(), tenant_id=world.tenant_id, start=world.start(), now=NOW
    )
    assert isinstance(bad, Refusal) and bad.reason == "run_as_not_allowed", f"no maker: {bad}"


async def test_an_agent_step_on_openai_needs_its_built_ins_before_the_run(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "set")
    world = await make_world(db_session, AGENT, "a", home="c1")
    openai = BackendConfig(backend="openai", profile="openai.persistent_workspace", model="gpt-5")
    await set_channel_backend(db_session, channel_ref(world.tenant_id, "discord", "c1"), openai)
    await db_session.commit()
    refused = await runs.start_run(
        world.sm, world.settings, tenant_id=world.tenant_id, start=world.start(), now=NOW
    )
    assert isinstance(refused, Refusal) and refused.reason == "backend_unsupported", refused
    assert "always gives its agent a shell" in refused.message, "OpenAI's shell refuses up front"
    test = await world.run(mode="test")
    assert test.mode == "test", "a test run leaves the shell to the step's turn"


async def test_an_agent_step_on_gemini_runs_with_a_model_gemini_has(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "set")
    wrong = {**AGENT, "a": {**AGENT["a"], "model": "gpt-5"}}
    world = await make_world(db_session, wrong, "a", home="c1")
    model = selectable_models("gemini")[0]
    gemini = BackendConfig(backend="gemini", profile="gemini.inline_reuse", model=model)
    await set_channel_backend(db_session, channel_ref(world.tenant_id, "discord", "c1"), gemini)
    await db_session.commit()
    refused = await runs.start_run(
        world.sm, world.settings, tenant_id=world.tenant_id, start=world.start(), now=NOW
    )
    assert isinstance(refused, Refusal) and refused.reason == "model_unavailable", refused
    world = await make_world(db_session, AGENT, "a", home="c1")
    await set_channel_backend(db_session, channel_ref(world.tenant_id, "discord", "c1"), gemini)
    await db_session.commit()
    started = await runs.start_run(
        world.sm, world.settings, tenant_id=world.tenant_id, start=world.start(), now=NOW
    )
    assert not isinstance(started, Refusal), f"a step on Gemini runs: {started}"


async def test_executor_seam_retries_then_succeeds(db_session: AsyncSession) -> None:
    world = await make_world(db_session, AGENT, "a")
    run = await world.run()
    assert (await world.steps(run.id))["a"].status == "ready", (
        "the agent step waits for the steps loop"
    )
    await world.execute(await world.claim(run.id, "a"), engine.Failed("retryable", "overloaded"))
    step = (await world.steps(run.id))["a"]
    assert step.status == "ready" and step.ready_at == NOW + timedelta(seconds=20), (
        f"backoff: {step}"
    )
    later = NOW + timedelta(seconds=30)
    async with world.sm() as s:
        due = await workflow_runs.ready_steps(s, now=later, limit=5)
    assert [d[0] for d in due] == [step.id], "the retry is due after its backoff"
    await world.execute(
        await world.claim(run.id, "a", later), engine.Succeeded({"x": 1}), now=later
    )
    done = await world.get(run.id)
    assert done.status == "succeeded", f"the second attempt finishes the run: {done}"
    types = await world.verified(run.id)
    assert types.count("step.retry_scheduled") == 1, types
    async with world.sm() as s:
        attempts = await workflow_runs.list_attempts(s, step.id)
    assert [a.status for a in attempts] == ["failed", "succeeded"], "one attempt row each"
    async with world.sm() as s:
        state = run_views.project(await run_views.event_views(s, done))
    [shown] = [x for x in state.steps if x.key == "a"]
    first = shown.attempts[0].error
    assert first is not None and first["class"] == "retryable", "the attempt shows why it failed"


async def test_a_missing_executor_fails_the_step_fatally(db_session: AsyncSession) -> None:
    world = await make_world(db_session, AGENT, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    await runs.execute(world.sm, world.settings, {}, claimed, clock=lambda: NOW)
    failed = await world.get(run.id)
    assert (failed.status, failed.failure_reason) == ("failed", "step_failed"), f"{failed}"
    assert (await world.steps(run.id))["a"].error_class == "fatal", "no executor is fatal"


async def test_cancel_makes_the_running_settle_stale(db_session: AsyncSession) -> None:
    world = await make_world(db_session, AGENT, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    assert await runs.cancel_run(
        world.sm, world.settings, run_id=run.id, account_id=world.owner, now=NOW
    )
    settled = await runs.settle(
        world.sm,
        world.settings,
        step_id=claimed.step.id,
        generation=claimed.step.generation,
        outcome=engine.Succeeded(),
        now=NOW,
    )
    assert not settled, "a cancelled step's late result is refused"
    after = await world.get(run.id)
    assert (after.status, after.failure_reason) == ("cancelled", "cancelled_by"), f"{after}"
    assert (await world.steps(run.id))["a"].status == "cancelled", "the step is cancelled"
    await world.verified(run.id)


async def test_a_result_past_the_runs_output_cap_fails_its_step(db_session: AsyncSession) -> None:
    world = await make_world(db_session, AGENT, "a")
    capped = world.settings.workflows.model_copy(update={"run_output_max_bytes": 10})
    world.settings = world.settings.model_copy(update={"workflows": capped})
    run = await world.run()
    await world.execute(await world.claim(run.id, "a"), engine.Succeeded({"text": "x" * 20}))
    step = (await world.steps(run.id))["a"]
    assert (step.status, step.error_class, step.output) == ("failed", "fatal", None)


async def test_redrive_reruns_the_failed_step_on_the_same_run(db_session: AsyncSession) -> None:
    world = await make_world(db_session, AGENT, "a")
    run = await world.run()
    await world.execute(await world.claim(run.id, "a"), engine.Failed("agent", "no"))
    assert (await world.get(run.id)).status == "failed", "the agent failure fails the run"
    redriven = await runs.redrive(
        world.sm, world.settings, run_id=run.id, account_id=world.owner, now=NOW
    )
    assert not isinstance(redriven, Refusal) and redriven.status == "running", f"{redriven}"
    await world.execute(await world.claim(run.id, "a"), engine.Succeeded({"x": 2}))
    done = await world.get(run.id)
    assert (done.status, done.redrive_count, done.failure_reason) == ("succeeded", 1, None), (
        f"{done}"
    )
    assert "run.redriven" in await world.verified(run.id), "the redrive is in the ledger"


async def test_fork_copies_upstream_outputs_and_starts_at_the_node(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "a": {"kind": "agent", "instructions": "One", "next": "b"},
        "b": {"kind": "agent", "instructions": "Two", "next": "f"},
        "f": {"kind": "finish", "output": "${{ steps.b.output }}"},
    }
    world = await make_world(db_session, nodes, "a")
    source = await world.run()
    await world.execute(await world.claim(source.id, "a"), engine.Succeeded({"x": 1}))
    fork = await world.run(fork_of=(source.id, "b"))
    steps = await world.steps(fork.id)
    assert (steps["a"].reused, steps["a"].output) == ("fork", {"x": 1}), "a is copied"
    assert steps["b"].status == "ready" and fork.forked_from_run_id == source.id, f"{steps}"
    assert "run.forked_from" in await world.verified(fork.id), "the fork names its source"


async def test_lost_worker_after_a_send_is_unknown_until_the_owner_decides(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, AGENT, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    async with world.sm.begin() as s:
        await workflow_runs.mark_send_intent(s, step_id=claimed.step.id, now=NOW)
    late = NOW + timedelta(minutes=10)
    async with world.sm() as s:
        expired = await workflow_runs.expired_leases(s, now=late, limit=5)
    assert expired == [claimed.step.id], "the lease ran out"
    await runs.reclaim(world.sm, world.settings, step_id=claimed.step.id, now=late)
    waiting = await world.get(run.id)
    assert (waiting.status, waiting.waiting_reason) == ("waiting", "unknown"), f"{waiting}"
    decided = await runs.decide_unknown(
        world.sm,
        world.settings,
        step_id=claimed.step.id,
        decision="skip",
        account_id=world.owner,
        now=late,
        output={"x": 3},
    )
    done = await world.get(run.id)
    assert decided and done.status == "succeeded", f"skip with an output finishes: {done}"
    types = await world.verified(run.id)
    assert {"step.unknown", "step.resolved_by", "run.waiting"} <= set(types), types


async def test_only_an_editor_skips_an_unknown_step_with_an_output(
    db_session: AsyncSession,
) -> None:
    """The skip's output feeds later steps, so a runner may retry or fail but not skip."""
    world = await make_world(db_session, AGENT, "a")
    env = await _runner(db_session, world)
    run = await world.run(triggered_by={"kind": "person", "account_id": str(env.who.account_id)})
    claimed = await world.claim(run.id, "a")
    async with world.sm.begin() as s:
        await workflow_runs.mark_send_intent(s, step_id=claimed.step.id, now=NOW)
    late = NOW + timedelta(minutes=10)
    await runs.reclaim(world.sm, world.settings, step_id=claimed.step.id, now=late)
    with pytest.raises(service.Forbidden, match="skip"):
        await service.decide(env, run.id, "skip", {"x": 3})
    failed = await service.decide(env, run.id, "fail")
    assert failed.status == "failed", f"a runner can fail their own run's step: {failed}"


async def test_lost_worker_before_a_send_runs_again(db_session: AsyncSession) -> None:
    world = await make_world(db_session, AGENT, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    await runs.reclaim(
        world.sm, world.settings, step_id=claimed.step.id, now=NOW + timedelta(minutes=10)
    )
    step = (await world.steps(run.id))["a"]
    assert step.status == "ready" and step.generation == claimed.step.generation, f"retried: {step}"


async def test_a_gate_refusal_waits_blocked_then_resumes(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = await make_world(db_session, AGENT, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")

    async def depleted(*_: object, **__: object) -> str:
        return "balance_depleted"

    monkeypatch.setattr(preflight, "spend_gate", depleted)
    await world.execute(claimed, engine.Succeeded())
    blocked = await world.get(run.id)
    assert (blocked.status, blocked.waiting_reason) == ("waiting", "blocked"), f"{blocked}"
    monkeypatch.undo()
    later = NOW + timedelta(minutes=20)
    async with world.sm() as s:
        [wait] = await workflow_runs.due_waits(s, kind="blocked", now=later, limit=5)
    await runs.recheck_blocked(world.sm, world.settings, wait, now=later)
    assert (await world.steps(run.id))["a"].status == "ready", "the cleared gate readies the step"
    assert (await world.get(run.id)).status == "running", "the run resumes"


ACTION: dict[str, Any] = {
    "a": {"kind": "action", "tool": "daimon-mcp/read_window", "next": "f"},
    "f": {"kind": "finish"},
}


async def test_a_run_of_free_steps_finishes_on_an_empty_balance_and_an_agent_step_is_held(
    db_session: AsyncSession,
) -> None:
    """The workspace is prepaid with nothing in it: only a run that can cost money is held."""
    results: dict[str, str] = {}
    for name, nodes in (("free", ACTION), ("agent", AGENT)):
        world = await make_world(db_session, nodes, "a")
        await db_session.execute(
            update(Tenant).where(Tenant.id == world.tenant_id).values(funding_mode="prepaid")
        )
        await db_session.commit()
        started = await runs.start_run(
            world.sm, world.settings, tenant_id=world.tenant_id, start=world.start(), now=NOW
        )
        if isinstance(started, Refusal):
            results[name] = started.reason
            continue
        await world.execute(await world.claim(started.id, "a"), engine.Succeeded())
        results[name] = (await world.get(started.id)).status
    assert results == {"free": "succeeded", "agent": "balance_depleted"}, results


async def test_a_blocked_step_fails_with_the_gate_reason_after_a_day(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = await make_world(db_session, AGENT, "a")
    run = await world.run()

    async def capped(*_: object, **__: object) -> str:
        return "cap_exceeded"

    monkeypatch.setattr(preflight, "spend_gate", capped)
    await world.execute(await world.claim(run.id, "a"), engine.Succeeded())
    later = NOW + timedelta(days=1, minutes=1)
    async with world.sm() as s:
        [wait] = await workflow_runs.due_waits(s, kind="blocked", now=later, limit=5)
    await runs.recheck_blocked(world.sm, world.settings, wait, now=later)
    failed = await world.get(run.id)
    assert (failed.status, failed.failure_reason) == ("failed", "cap_exceeded"), f"{failed}"


async def test_test_runs_use_the_draft_and_pinned_outputs(db_session: AsyncSession) -> None:
    world = await make_world(db_session, AGENT, "a")
    run = await world.run(mode="test", pinned={"a": {"output": {"x": 9}}})
    assert (run.mode, run.status) == ("test", "succeeded"), (
        f"the pinned agent step is reused: {run}"
    )
    assert (await world.steps(run.id))["f"].output == {"x": 9}, "Finish reads the pinned output"


async def test_runs_over_the_active_limit_queue(db_session: AsyncSession) -> None:
    world = await make_world(db_session, AGENT, "a", max_active_runs=1)
    first = await world.run()
    second = await world.run()
    assert (first.status, second.status) == ("running", "queued"), "the second run queues"
    await world.execute(await world.claim(first.id, "a"), engine.Succeeded())
    assert await runs.promote_queued(world.sm, world.settings, second.id, now=NOW), "room again"
    assert (await world.get(second.id)).status == "running", "the queued run begins"


async def test_a_card_field_that_fails_is_said_once_in_the_ledger(
    db_session: AsyncSession,
) -> None:
    card = {"fields": {"good": "${{ run.number }}", "bad": "${{ 1 / 0 }}"}}
    world = await make_world(db_session, AGENT, "a", spec_fields={"card": card})
    run = await world.run()
    await world.execute(await world.claim(run.id, "a"), engine.Succeeded())
    async with world.sm() as s:
        events = await list_events(s, run.id, types=["step.warning"])
    assert [e.data["field"] for e in events] == ["bad"], "said at the first card, not again"


async def test_label_and_key_read_the_start_context_and_a_bad_key_is_named(
    db_session: AsyncSession,
) -> None:
    fields = {
        "label": "${{ workflow.name }} by ${{ trigger.kind }}",
        "concurrency": {"key": "${{ trigger.key }}-${{ run.mode }}"},
    }
    world = await make_world(db_session, AGENT, "a", spec_fields=fields)
    run = await world.run()
    assert (run.label, run.concurrency_key) == ("T by manual", "manual-live"), "full context"
    unlabeled = await make_world(db_session, AGENT, "a", spec_fields={"label": "${{ nope }}"})
    plain = await unlabeled.run()
    assert plain.label is None and "step.warning" in await unlabeled.verified(plain.id), "warned"
    bad = await make_world(db_session, AGENT, "a", spec_fields={"concurrency": {"key": "nope"}})
    refused = await runs.start_run(
        bad.sm, bad.settings, tenant_id=bad.tenant_id, start=bad.start(), now=NOW
    )
    assert isinstance(refused, Refusal) and "concurrency key nope" in refused.message, refused


async def test_a_workflow_whose_owner_left_says_so(db_session: AsyncSession) -> None:
    world = await make_world(db_session, AGENT, "a")
    await db_session.execute(
        update(Workflow).where(Workflow.id == world.workflow_id).values(status="needs_owner")
    )
    await db_session.commit()
    refused = await runs.start_run(
        world.sm, world.settings, tenant_id=world.tenant_id, start=world.start(), now=NOW
    )
    assert isinstance(refused, Refusal) and "owner left" in refused.message, refused


async def test_a_test_run_does_not_compete_with_the_live_run_for_its_slot(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, AGENT, "a", max_active_runs=1)
    live = await world.run()
    test = await world.run(mode="test")
    assert (live.status, test.status) == ("running", "running"), "the test run starts beside it"
    queued = await world.run(mode="test")
    assert queued.status == "queued", "test runs still queue behind each other"


async def test_deadline_and_budget_end_the_run(db_session: AsyncSession) -> None:
    world = await make_world(db_session, AGENT, "a")
    run = await world.run()
    end = engine.RunEnd("timed_out", reason="deadline", message="The run passed its deadline")
    assert await runs.stop_run(world.sm, world.settings, run_id=run.id, end=end, now=NOW)
    assert (await world.get(run.id)).status == "timed_out", "the deadline times the run out"
    assert run.deadline_at == NOW + timedelta(days=7), "the default deadline is a week"
    assert run.budget_usd == 5, "the default run budget comes from the feature"


async def test_a_step_over_its_own_budget_stops_with_the_reason(db_session: AsyncSession) -> None:
    """A step's `budget_usd`, else `defaults.budget_usd`: stopped mid-step by the heartbeat,
    and refused at the start of an attempt that already spent it."""
    nodes = {
        "a": {"kind": "agent", "instructions": "x", "budget_usd": 0.5, "on_error": "b"},
        "b": {"kind": "agent", "instructions": "y"},
    }
    world = await make_world(db_session, nodes, "a", spec_fields={"defaults": {"budget_usd": 0.2}})
    run = await world.run()
    claimed = await world.claim(run.id, "a")

    async def spend(step_id: uuid.UUID, usd: str) -> None:
        async with world.sm.begin() as s:
            await workflow_runs.add_cost(s, run_id=run.id, step_id=step_id, cost_usd=Decimal(usd))

    await spend(claimed.step.id, "0.4")
    async with world.sm() as s:
        (costly,) = await workflow_runs.costly_running_steps(s, limit=10)
    assert not await runs.stop_over_budget(world.sm, world.settings, costly, now=NOW), "under"
    await spend(claimed.step.id, "0.1")
    async with world.sm() as s:
        (costly,) = await workflow_runs.costly_running_steps(s, limit=10)
    assert await runs.stop_over_budget(world.sm, world.settings, costly, now=NOW), "at budget"
    stopped = (await world.steps(run.id))["a"]
    assert (stopped.status, stopped.error_message) == (
        "failed",
        "The step spent its $0.50 budget.",
    ), f"stopped mid-step: {stopped}"

    await spend((await world.steps(run.id))["b"].id, "0.2")
    with capture_logs() as logs:
        await world.execute(await world.claim(run.id, "b"))  # no outcome: the executor never runs
    (log,) = [e for e in logs if e["event"] == "workflow.step.refused"]
    assert (log["step"], log["reason"]) == ("b", "step_over_budget"), "the log names the rule"
    refused = (await world.steps(run.id))["b"]
    assert refused.error_message == "The step spent its $0.20 budget.", f"{refused}"
    ended = await world.get(run.id)
    assert (ended.status, ended.failure_reason) == ("failed", "step_over_budget"), f"{ended}"


async def test_the_ledger_is_append_only(db_session: AsyncSession) -> None:
    world = await make_world(db_session, INLINE, "b")
    run = await world.run(inputs={"n": 0})
    for statement in (
        update(WorkflowRunEvent).where(WorkflowRunEvent.run_id == run.id).values(type="x"),
        delete(WorkflowRunEvent).where(WorkflowRunEvent.run_id == run.id),
    ):
        async with world.sm.begin() as s:
            with pytest.raises(DBAPIError, match="append-only"):
                await s.execute(statement)
            await s.rollback()
    async with world.sm.begin() as s:
        await workflow_runs.delete_runs(s, [run.id])
    assert await db_session.scalar(select(WorkflowRunEvent.seq)) is None, "a run delete cascades"
    assert await db_session.scalar(select(WorkflowStep.id)) is None, "with its steps"


async def test_lane_usage_is_tagged_and_rolled_up_to_step_and_run(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, AGENT, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    async with world.sm.begin() as s:
        attempt = await workflow_runs.running_attempt(s, claimed.step.id)
        assert attempt is not None, "the claim opened an attempt"
        await workflow_runs.set_attempt_session(
            s, attempt_id=attempt.id, session_id="ses_l", now=NOW
        )
    for event_id in ("evt_1", "evt_1", "evt_2"):  # a replay rolls up once
        await usage_recording.record_turn_usage(
            sessionmaker=world.sm,
            tenant_id=world.tenant_id,
            platform_user_id=None,
            managed_session_id="ses_l",
            model_id="claude-opus-4-7",
            event=BetaManagedAgentsSpanModelRequestEndEvent(
                id=event_id,
                is_error=False,
                model_request_start_id="start_1",
                model_usage=ma_model_usage(input_tokens=1000, output_tokens=500),
                processed_at=NOW + timedelta(minutes=1),
                type="span.model_request_end",
            ),
            pricing=MODEL_PRICING["claude-opus-4-7"],
            workflow_run_id=run.id,
        )
    async with world.sm() as s:
        tags = (
            await s.execute(
                select(UsageEvent.workflow_run_id, UsageEvent.workflow_step_id).distinct()
            )
        ).all()
        debits = await tenant_ledger.get_balance(s, tenant_id=world.tenant_id)
    assert tags == [(run.id, claimed.step.id)], f"usage rows name the run and step: {tags}"
    step = (await world.steps(run.id))["a"]
    total = (await world.get(run.id)).cost_usd
    assert step.cost_usd == total == -debits > 0, f"step and run carry the debits: {step}"


async def test_private_reach_follows_who_can_read_the_limited_channel(
    db_session: AsyncSession,
) -> None:
    deliver = {"f": {"kind": "finish", "deliver": {"to": "C_PRIVATE", "message": "hi"}}}
    world = await make_world(db_session, deliver, "f", home="C_OPEN")
    await set_access_policy(
        db_session,
        tenant_id=world.tenant_id,
        policy=TenantAccessPolicy(channel_rules={"C_PRIVATE": ChannelRule(readers="inside")}),
    )
    await db_session.commit()
    async with world.sm() as session:
        row = await workflows_store.get_workflow(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
    assert row is not None, "the world's workflow"
    place = preflight.Place(
        world.tenant_id, row, parse_spec(row.draft_spec), 0, "live", world.owner
    )
    asked: list[str] = []

    def reads(member: bool | None) -> preflight.MayRead:
        async def may_read(_account: uuid.UUID, channel: str) -> bool | None:
            asked.append(channel)
            return member

        return may_read

    reached = await preflight.private_reach(db_session, place, world.owner, reads(True))
    assert (reached, asked) == (None, ["C_PRIVATE"]), "a member may; open channels ask nothing"
    refused = await preflight.private_reach(db_session, place, world.owner, reads(False))
    assert refused is not None and refused.reason == "private_channel", f"{refused}"
    assert "C_PRIVATE" in refused.message, "someone who cannot read the channel is refused"
    unverified = await preflight.private_reach(db_session, place, world.owner, reads(None))
    assert unverified is not None and unverified.reason == "member_read_unverified", unverified
    assert "member_read_unverified" in preflight.GATE_REASONS, "an unread member list waits"


async def test_a_step_check_reads_only_the_step_it_runs(db_session: AsyncSession) -> None:
    nodes = {
        "c": {"kind": "code", "source": "print(1)", "next": "f"},
        "f": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "c")
    world.settings = world.settings.model_copy(
        update={"features": {"workflows": "on", "workflow_code": "off"}}
    )
    async with world.sm() as session:
        row = await workflows_store.get_workflow(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
    assert row is not None, "the world's workflow"
    place = preflight.Place(
        world.tenant_id, row, parse_spec(row.draft_spec), 0, "live", world.owner
    )

    async def checked(node_id: str | None) -> str | None:
        result = await preflight.check(world.sm, world.settings, place, now=NOW, node_id=node_id)
        return result.reason if isinstance(result, Refusal) else None

    assert await checked(None) == "code_off", "the whole run needs code on"
    assert await checked("c") == "code_off", "the code step needs code on"
    assert await checked("f") is None, "a later step that runs no code is not held back"


async def test_a_fork_onto_the_live_version_runs_the_live_version(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "a": {"kind": "agent", "instructions": "One", "next": "f"},
        "f": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "a")
    source = await world.run()
    await world.execute(await world.claim(source.id, "a"), engine.Succeeded({"x": 1}))
    flow = await workflows_store.get_workflow(
        db_session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
    )
    assert flow is not None
    await workflows_store.publish_version(
        db_session,
        tenant_id=world.tenant_id,
        workflow_id=world.workflow_id,
        spec=flow.draft_spec,
        spec_hash="h2",
        source="web",
        published_by=world.owner,
    )
    await db_session.commit()
    env = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    forked = await service.rerun(env, source.id, step="f")
    live = await service.rerun(env, source.id, step="f", version="live")
    assert (forked.version, live.version) == (1, 2), "a fork keeps its source's unless told"


async def _runner(db_session: AsyncSession, world: World) -> Env:
    """A person with the runner role on the shared workflow."""
    runner = Account(tenant_id=world.tenant_id)
    db_session.add(runner)
    await db_session.commit()
    async with world.sm.begin() as s:
        await workflows_store.update_settings(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, visibility="shared"
        )
        await workflows_store.set_access(
            s,
            tenant_id=world.tenant_id,
            workflow_id=world.workflow_id,
            role="runner",
            granted_by=world.owner,
            account_id=runner.id,
        )
    return Env(world.sm, world.settings, Who(world.tenant_id, runner.id), NOW)


async def test_a_runner_reruns_only_the_live_version(db_session: AsyncSession) -> None:
    """Rerunning in test mode needs edit rights, as starting a test run does."""
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    env = await _runner(db_session, world)
    source = await world.run(triggered_by={"kind": "person", "account_id": str(env.who.account_id)})
    with pytest.raises(service.Forbidden, match="owner or an editor"):
        await service.rerun(env, source.id, version="draft")
    again = await service.rerun(env, source.id)
    assert not again.test, "a plain rerun runs the live version"


async def test_a_paused_workflow_tells_who_can_resume_it_to_resume_it(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    runner = await _runner(db_session, world)
    owner = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    admin = Env(world.sm, world.settings, Who(world.tenant_id, runner.who.account_id, True), NOW)
    people = {"owner": owner, "runner": runner, "admin": admin}
    sources = {
        name: await world.run(triggered_by={"kind": "person", "account_id": str(e.who.account_id)})
        for name, e in people.items()
    }
    async with world.sm.begin() as s:
        await workflows_store.set_status(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, status="paused"
        )
    resume = "Resume it to run it."
    words = {"owner": resume, "runner": "Ask its owner.", "admin": resume}
    for name, env in people.items():
        want = f"This workflow is paused. {words[name]}"
        with pytest.raises(service.Refused) as started:
            await service.start(env, world.workflow_id, {})
        with pytest.raises(service.Refused) as again:
            await service.rerun(env, sources[name].id)
        assert (str(started.value), str(again.value)) == (want, want), name


async def test_a_run_in_progress_goes_on_while_its_workflow_is_paused(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, AGENT, "a")
    run = await world.run()
    async with world.sm.begin() as s:
        await workflows_store.set_status(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, status="paused"
        )
    env = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    with pytest.raises(service.Refused, match="runs in progress. Cancel them first"):
        await service.delete(env, world.workflow_id)
    await world.execute(await world.claim(run.id, "a"), engine.Succeeded("done"))
    assert {k: v.status for k, v in (await world.steps(run.id)).items()} == {
        "a": "succeeded",
        "f": "succeeded",
    }


PRIVATE_FLOW: dict[str, Any] = {
    "p": {"kind": "agent", "instructions": "Read my notes", "memory": "personal", "next": "a"},
    "a": {"kind": "agent", "instructions": "Go on", "next": "post"},
    "post": {"kind": "post", "to": "run_as", "message": "${{ steps.p.output }}", "next": "f"},
    "f": {"kind": "finish"},
}


async def test_a_private_steps_result_reaches_only_the_person_it_runs_as(
    db_session: AsyncSession,
) -> None:
    """`memory: personal` output stays the run-as person's on every route: another step's
    context, the step's detail and the post reading it, its files, a fork and a test pin."""
    from daimon.core.workflows import step_tools

    world = await make_world(db_session, PRIVATE_FLOW, "p")
    as_person = await _runner(db_session, world)
    person = as_person.who.account_id
    await world.made_by(person)
    run = await world.run()
    file = {"file_id": "f1", "filename": "notes.txt", "mime_type": "text/plain", "size_bytes": 3}
    async with world.sm.begin() as s:
        await workflow_runs.save_steps(
            s, tenant_id=world.tenant_id, run_id=run.id,
            steps={("p", 1): {"status": "succeeded", "output": "secret", "summary": "s",
                              "files": [file]},
                   ("a", 1): {"status": "ready"}, ("post", 1): {"status": "succeeded"}},
        )  # fmt: skip
        p = (await world.steps(run.id))["p"]
        await workflow_runs.add_activity(
            s, tenant_id=world.tenant_id, step_id=p.id, kind="note", text="read notes", now=NOW
        )
    claimed = await world.claim(run.id, "a")
    async with world.sm() as s:
        attempt = await workflow_runs.running_attempt(s, claimed.step.id)
        assert attempt is not None
        spec = await runs.run_spec(s, run)
        node = spec.nodes["a"]
        grant = step_tools.Grant(run, claimed.step, attempt, spec, node)  # type: ignore[arg-type]
        assert "secret" not in await step_tools.context_text(s, grant), "another step's context"
        for key in ("p", "post"):
            hidden = await run_views.step_detail(s, run, key, None, now=NOW, private=True)
            assert hidden is not None and (hidden.output, hidden.files, hidden.input) == (
                None, [], {},
            ) and hidden.activity == [], f"{key}: {hidden}"  # fmt: skip
        shown = await run_views.step_detail(s, run, "p", None, now=NOW)
        assert shown is not None and shown.output == "secret" and shown.activity, shown
    owner = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    with pytest.raises(service.NotFound):
        await service.run_file(owner, run.id, "f1")
    assert (await service.run_file(as_person, run.id, "f1")).file_id == "f1"
    assert await service._pins(owner, run.id, ["p"]) == {}, "another person pins nothing"  # pyright: ignore[reportPrivateUsage]
    assert "p" in await service._pins(as_person, run.id, ["p"])  # pyright: ignore[reportPrivateUsage]
    pinned = await service._pins(as_person, run.id, ["post"])  # pyright: ignore[reportPrivateUsage]
    assert "post" in pinned, "the post reading it is the person's own"
    assert await service._pins(owner, run.id, ["post"]) == {}, "and nobody else's"  # pyright: ignore[reportPrivateUsage]
    for runner, copied in ((world.owner, None), (person, "secret")):
        fork = await world.run_by(runner, fork_of=(run.id, "f"))
        steps = await world.steps(fork.id)
        assert (steps["p"].output if "p" in steps else None) == copied, f"fork as {runner}"
        assert ("post" in steps) is (copied is not None), f"the post's text, fork as {runner}"


async def test_a_private_steps_file_warnings_name_its_files_only_to_the_person_it_runs_as(
    db_session: AsyncSession,
) -> None:
    from daimon.core.delivery import DeliveryOutcome, JobPoster, poll_once
    from daimon.core.workflows.post_step import PostStepExecutor

    world = await make_world(db_session, PRIVATE_FLOW, "p")
    await world.made_by((await _runner(db_session, world)).who.account_id)
    run = await world.run()
    kept = "`salaries.xlsx` (300 MB) was too large to keep, so the step went without it."
    sent = "`salaries.xlsx` (30 MB) was too large to attach, so the post went without it."
    async with world.sm.begin() as s:
        await workflow_runs.save_steps(
            s, tenant_id=world.tenant_id, run_id=run.id,
            steps={("p", 1): {"status": "succeeded", "output": "secret"},
                   ("a", 1): {"status": "succeeded"}, ("post", 1): {"status": "ready"}},
        )  # fmt: skip
        await append_events(
            s,
            run_id=run.id,
            events=[NewEvent(engine.STEP_WARNING, "p", engine.files_warning(kept))],
            actor="engine",
            at=NOW,
        )
    claimed = await world.claim(run.id, "post")
    post = {"post": PostStepExecutor(world.sm, lambda: NOW)}
    await runs.execute(world.sm, world.settings, post, claimed, clock=lambda: NOW)  # type: ignore[arg-type]

    async def routine(row: object) -> DeliveryOutcome:
        raise AssertionError("no routine is due")

    async def workflow(row: object) -> DeliveryOutcome:
        return DeliveryOutcome(status="delivered", warnings=(sent,))

    jobs = JobPoster(routine, workflow)  # type: ignore[arg-type]
    assert await poll_once(world.sm, platform="discord", post=jobs, now=NOW)
    async with world.sm() as s:
        fresh = await world.get(run.id)
        shown = await run_views.event_views(s, fresh)
        hidden = await run_views.event_views(s, fresh, private=True)

    def warned(views: list[run_views.RunEvent]) -> list[tuple[str | None, str]]:
        return [(v.step, v.detail) for v in views if v.type == engine.STEP_WARNING]

    assert warned(shown) == [("p", kept), ("post", sent)], "keyed to the step and post"
    assert warned(hidden) == [
        ("p", run_views.PRIVATE_FILE_CUT),
        ("post", run_views.PRIVATE_FILE_CUT),
    ], "another reader never sees a private file's name"


async def test_a_private_step_reads_the_private_steps_before_it_and_others_do_not(
    db_session: AsyncSession,
) -> None:
    from daimon.core.workflows import step_tools

    flow: dict[str, Any] = {
        "p": {"kind": "agent", "instructions": "Notes", "memory": "personal", "next": "q"},
        "q": {"kind": "agent", "instructions": "More", "memory": "personal", "next": "a"},
        "a": {"kind": "agent", "instructions": "Go on", "next": "f"},
        "f": {"kind": "finish"},
    }
    world = await make_world(db_session, flow, "p")
    await world.made_by((await _runner(db_session, world)).who.account_id)
    run = await world.run()
    async with world.sm.begin() as s:
        await workflow_runs.save_steps(
            s, tenant_id=world.tenant_id, run_id=run.id,
            steps={("p", 1): {"status": "succeeded", "output": "secret"},
                   ("q", 1): {"status": "ready"}, ("a", 1): {"status": "ready"}},
        )  # fmt: skip
    for key, sees in (("q", True), ("a", False)):
        claimed = await world.claim(run.id, key)
        async with world.sm() as s:
            attempt = await workflow_runs.running_attempt(s, claimed.step.id)
            assert attempt is not None
            spec = await runs.run_spec(s, run)
            grant = step_tools.Grant(run, claimed.step, attempt, spec, spec.nodes[key])  # type: ignore[arg-type]
            assert ("secret" in await step_tools.context_text(s, grant)) is sees, key


async def test_only_the_run_as_person_or_an_admin_redrives_a_private_run(
    db_session: AsyncSession,
) -> None:
    """Its steps read that person's memory; an owner who did not start it can't restart it."""
    world = await make_world(db_session, PRIVATE_FLOW, "p")
    await world.made_by((await _runner(db_session, world)).who.account_id)
    run = await world.run(trigger_kind="schedule", triggered_by={"kind": "schedule"})
    await world.execute(await world.claim(run.id, "p"), engine.Failed("agent", "no"))
    assert (await world.get(run.id)).status == "failed"
    as_owner = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    with pytest.raises(service.Forbidden):
        await service.redrive(as_owner, run.id)
    admin = Env(world.sm, world.settings, Who(world.tenant_id, world.owner, admin=True), NOW)
    assert (await service.redrive(admin, run.id)).status == "running"


async def test_only_the_run_as_person_or_an_admin_retries_a_private_runs_unknown_step(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, PRIVATE_FLOW, "p")
    await world.made_by((await _runner(db_session, world)).who.account_id)
    run = await world.run(trigger_kind="schedule", triggered_by={"kind": "schedule"})
    claimed = await world.claim(run.id, "p")
    async with world.sm.begin() as s:
        await workflow_runs.mark_send_intent(s, step_id=claimed.step.id, now=NOW)
    await runs.reclaim(
        world.sm, world.settings, step_id=claimed.step.id, now=NOW + timedelta(minutes=10)
    )
    as_owner = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    with pytest.raises(service.Forbidden, match="restart"):
        await service.decide(as_owner, run.id, "retry")
    admin = Env(world.sm, world.settings, Who(world.tenant_id, world.owner, admin=True), NOW)
    assert (await service.decide(admin, run.id, "retry")).status == "running"


async def test_the_sweep_deletes_every_expired_run_in_batches(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A workspace with more expired runs than one batch loses all of them in one pass."""
    world = await make_world(db_session, INLINE, "b")
    for _ in range(3):
        await world.run(inputs={"n": 3})
    monkeypatch.setattr(runs, "_SWEEP_BATCH", 2)

    async def days(_: uuid.UUID) -> int:
        return 1

    await runs.sweep(world.sm, world.settings, now=NOW + timedelta(days=2), retention_days=days)
    left = await db_session.scalar(select(func.count()).select_from(WorkflowRun))
    assert left == 0, f"every run past retention goes: {left} left"


async def test_a_sealed_run_shows_others_how_it_went_and_only_its_owner_what_it_made(
    db_session: AsyncSession,
) -> None:
    sealed = {"sealed": True, "visibility": "private"}
    world = await make_world(db_session, INLINE, "b", spec_fields=sealed)
    with pytest.raises(AssertionError, match="grant_needs_review"):
        await world.run_by(world.owner, inputs={"n": 3})
    assert await world.grant_all() == ["sealed"], "an unapproved seal never runs"
    run = await world.run_by(world.owner, inputs={"n": 3})
    owner = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    other = Account(tenant_id=world.tenant_id)
    db_session.add(other)
    await db_session.commit()
    admin = Env(world.sm, world.settings, Who(world.tenant_id, other.id, admin=True), NOW)
    mine = await service.get_run(owner, run.id)
    assert mine.inputs == {"n": 3}, "the owner sees everything"
    assert (await service.step(owner, run.id, "f", None)).output == {"double": 6}
    seen = await service.get_run(admin, run.id)
    assert (seen.status, seen.inputs) == ("succeeded", {}), seen
    assert [s.status for s in seen.steps] == [s.status for s in mine.steps], "steps still show"
    assert (await service.step(admin, run.id, "f", None)).output is None
    events, _ = await service.run_events(admin, run.id)
    assert "6" not in str([e.data for e in events]), "no ledger row carries what it made"
    for start, words in [
        (world.start(inputs={"n": 3}, run_as_account_id=other.id), "runs only as its owner"),
        (world.start(run_as_account_id=other.id, rerun_of=run.id, mode="test"), "ran as"),
    ]:
        refused = await runs.start_run(
            world.sm, world.settings, tenant_id=world.tenant_id, start=start, now=NOW
        )
        assert isinstance(refused, Refusal) and words in refused.message, refused
    with pytest.raises(service.Refused, match="stays private"):
        await service.patch(owner, world.workflow_id, service.Patch(visibility="shared"))
    async with world.sm.begin() as s:
        rejected = NewEvent("step.contract_rejected", "f", {"errors": ["output.leak is extra"]})
        await append_events(s, run_id=run.id, events=[rejected], actor="engine", at=NOW)
    assert (await service.step(owner, run.id, "f", None)).rejections
    assert (await service.step(admin, run.id, "f", None)).rejections == []
    await db_session.execute(update(WorkflowRun).values(status="running"))
    await db_session.execute(
        update(WorkflowStep).values(status="unknown", error_message="read the leak")
    )
    await db_session.commit()
    mine_said = [a.detail for a in await service.attention(owner)]
    admin_said = [a.detail for a in await service.attention(admin)]
    assert mine_said == ["read the leak"] and len(admin_said) == 1, (mine_said, admin_said)
    assert "leak" not in admin_said[0], "a hidden step's error stays with its person"
    await db_session.execute(
        update(Workflow).where(Workflow.id == world.workflow_id).values(owner_account_id=other.id)
    )
    await db_session.commit()
    heir = Env(world.sm, world.settings, Who(world.tenant_id, other.id), NOW)
    assert (await service.get_run(heir, run.id)).inputs == {}, "a later owner sees none of it"


async def test_an_own_tool_credential_finds_only_its_running_action_steps_tool(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "a": {"kind": "action", "tool": "daimon-mcp/read_window", "next": "f"},
        "f": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    async with world.sm() as s:
        found = await runs.running_action_tool(
            s, tenant_id=world.tenant_id, run_id=run.id, step_id=claimed.step.id
        )
        other = await runs.running_action_tool(
            s, tenant_id=world.tenant_id, run_id=uuid.uuid4(), step_id=claimed.step.id
        )
    assert (found, other) == ("daimon-mcp/read_window", None)


async def test_a_sealed_version_keeps_finished_runs_for_its_own_days(
    db_session: AsyncSession,
) -> None:
    fields = {"sealed": True, "visibility": "private", "retention_days": 1}
    world = await make_world(db_session, INLINE, "b", spec_fields=fields)
    await world.grant_all()
    await world.run_by(world.owner, inputs={"n": 3})
    workflow = await db_session.get(Workflow, world.workflow_id)
    assert workflow is not None
    draft = {**workflow.draft_spec, "retention_days": 5}
    await db_session.execute(
        update(Workflow).where(Workflow.id == world.workflow_id).values(draft_spec=draft)
    )
    await db_session.commit()
    await world.run_by(world.owner, inputs={"n": 3}, mode="test")

    async def days(_: uuid.UUID) -> int:
        return 30

    await runs.sweep(world.sm, world.settings, now=NOW + timedelta(hours=12), retention_days=days)
    assert await db_session.scalar(select(func.count()).select_from(WorkflowRun)) == 2
    await runs.sweep(world.sm, world.settings, now=NOW + timedelta(days=2), retention_days=days)
    kept = await db_session.scalar(select(WorkflowRun.mode))
    assert kept == "test", "a test run keeps its own draft's days"
    await runs.sweep(world.sm, world.settings, now=NOW + timedelta(days=6), retention_days=days)
    assert await db_session.scalar(select(func.count()).select_from(WorkflowRun)) == 0


async def test_a_private_runs_failure_reads_as_a_workflow_not_a_routine() -> None:
    from daimon.core.stores.workflow_run_events import EventRow

    event = EventRow(
        run_id=uuid.uuid4(), seq=1, at=NOW, type="step.failed", step_key="a", actor="engine",
        data={"message": "secret detail"}, prev_hash="", hash="",
    )  # fmt: skip
    shown = run_views.event_view(event, {}, secret={"a"})
    assert shown.data["message"] == "Private workflow run failed.", shown
    shared = run_views.event_view(event, {}, secret={"b"})
    assert shared.data["message"] == "secret detail", "a shared step's failure shows its cause"
