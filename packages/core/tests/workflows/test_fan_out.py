"""For each items and Workflow node child runs, against the database."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import timedelta
from decimal import Decimal
from typing import Any

import pytest
from daimon.core.config import Settings
from daimon.core.stores import workflow_run_events, workflow_runs, workflow_waits
from daimon.core.workflows import engine, preflight, run_views, runs
from daimon.core.workflows.call_step import WorkflowStepExecutor
from daimon.core.workflows.preflight import Refusal
from daimon.testing.workflows import NOW, World, make_world
from sqlalchemy.ext.asyncio import AsyncSession


def each(concurrency: int = 2, tolerate: int = 0) -> dict[str, Any]:
    return {
        "each": {
            "kind": "for_each",
            "items": "${{ inputs.names }}",
            "as": "name",
            "do": {"kind": "agent", "instructions": "Look it up", "inputs": {"who": "${{ name }}"}},
            "concurrency": concurrency,
            "tolerate_failures": tolerate,
            "next": "f",
        },
        "f": {"kind": "finish", "output": "${{ steps.each.output }}"},
    }


NAMES = ["Acme", {"name": "Globex"}, "Initech"]


async def statuses(world: World, run_id: uuid.UUID) -> list[str]:
    items = await world.items(run_id)
    return [items[f"each[{i}]"].status for i in range(len(items))]


async def test_items_run_within_concurrency_and_output_in_item_order(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, each(), "each")
    run = await world.run(inputs={"names": NAMES})
    assert await statuses(world, run.id) == ["ready", "ready", "pending"], "two at once"
    second = await world.claim(run.id, "each[1]")
    assert second.step.lane and second.step.lane.endswith("@each[1]"), "each item has a lane"
    await world.execute(second, engine.Succeeded({"n": 1}))
    assert await statuses(world, run.id) == ["ready", "succeeded", "ready"], "the next starts"
    await world.execute(await world.claim(run.id, "each[0]"), engine.Succeeded({"n": 0}))
    await world.execute(await world.claim(run.id, "each[2]"), engine.Succeeded({"n": 2}))
    done = await world.get(run.id)
    assert done.status == "succeeded", f"{done}"
    steps = await world.steps(run.id)
    assert steps["f"].output == [{"n": 0}, {"n": 1}, {"n": 2}], "outputs in item order"
    assert steps["each"].summary == "3 of 3 items succeeded", steps["each"].summary
    async with world.sm() as s:
        events = await workflow_run_events.list_events(s, run.id)
    started = next(e for e in events if e.type == "step.started" and e.step_key == "each")
    assert started.data == {"attempt": 1, "total": 3}, "progress reads the total"
    item = next(e for e in events if e.type == "step.started" and e.step_key == "each[1]")
    assert item.data.get("lane") == second.step.lane, f"an item starts in its lane: {item.data}"
    ready = next(e for e in events if e.type == "step.ready" and e.step_key == "each[1]")
    assert ready.data["item"] == {"index": 1, "label": "Globex"}, "items carry a label"
    await world.verified(run.id)


async def test_a_for_each_with_too_many_files_keeps_the_most_a_step_keeps_and_says_so(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, each(concurrency=3), "each")
    run = await world.run(inputs={"names": NAMES})
    for i in range(3):
        files: tuple[dict[str, Any], ...] = tuple({"file_id": f"f{i}{n}"} for n in range(4))
        await world.execute(await world.claim(run.id, f"each[{i}]"), engine.Succeeded(files=files))
    steps = await world.steps(run.id)
    assert len(steps["each"].files) == engine.MAX_FILE_REFS, "twelve made, ten kept"
    async with world.sm() as s:
        events = await workflow_run_events.list_events(s, run.id, types=[engine.STEP_WARNING])
    assert [(e.step_key, e.data["message"]) for e in events] == [
        ("each", "Kept 10 of the 12 files this step made, the most a step keeps.")
    ], events


async def test_an_item_that_left_a_file_out_says_so_under_its_own_key(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, each(), "each")
    run = await world.run(inputs={"names": NAMES[:1]})
    cut = "`big.zip` (300 MB) was too large to keep, so the step went without it."
    await world.execute(await world.claim(run.id, "each[0]"), engine.Succeeded(dropped=(cut,)))
    async with world.sm() as s:
        events = await workflow_run_events.list_events(s, run.id, types=[engine.STEP_WARNING])
    assert [(e.step_key, e.data["message"]) for e in events] == [("each[0]", cut)], events


async def test_the_item_and_its_alias_reach_the_executor(db_session: AsyncSession) -> None:
    world = await make_world(db_session, each(), "each")
    run = await world.run(inputs={"names": NAMES})
    seen: list[Any] = []

    async def agent(work: runs.StepWork) -> engine.Outcome:
        seen.append((work.node.kind, work.context["name"], work.context["index"]))
        return engine.Succeeded()

    claimed = await world.claim(run.id, "each[1]")
    await runs.execute(world.sm, world.settings, {"agent": agent}, claimed, clock=lambda: NOW)
    assert seen == [("agent", {"name": "Globex"}, 1)], "the do node runs with its item"
    async with world.sm() as s:
        shown = await run_views.step_detail(s, run, "each[1]", None, now=NOW)
    assert shown is not None and shown.input == {"who": {"name": "Globex"}}, f"{shown}"


async def test_too_many_failures_fail_the_for_each_and_cancel_the_rest(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, each(concurrency=3, tolerate=1), "each")
    run = await world.run(inputs={"names": NAMES})
    await world.execute(await world.claim(run.id, "each[0]"), engine.Failed("agent", "no"))
    assert (await world.get(run.id)).status == "running", "one failure is tolerated"
    await world.execute(await world.claim(run.id, "each[2]"), engine.Failed("agent", "nope"))
    failed = await world.get(run.id)
    assert failed.status == "failed" and "2 of 3 items failed" in (failed.failure_message or "")
    assert await statuses(world, run.id) == ["failed", "cancelled", "failed"], "the rest stop"
    await world.verified(run.id)
    redriven = await runs.redrive(
        world.sm, world.settings, run_id=run.id, account_id=world.owner, now=NOW
    )
    assert not isinstance(redriven, Refusal), f"{redriven}"
    assert await statuses(world, run.id) == ["ready", "ready", "ready"], "redrive reruns items"


async def test_redrive_keeps_items_that_succeeded(db_session: AsyncSession) -> None:
    world = await make_world(db_session, each(concurrency=3), "each")
    run = await world.run(inputs={"names": NAMES})
    await world.execute(await world.claim(run.id, "each[0]"), engine.Succeeded({"n": 0}))
    await world.execute(await world.claim(run.id, "each[1]"), engine.Failed("agent", "no"))
    assert (await world.get(run.id)).status == "failed"
    await runs.redrive(world.sm, world.settings, run_id=run.id, account_id=world.owner, now=NOW)
    assert await statuses(world, run.id) == ["succeeded", "ready", "ready"], "the rest rerun"


async def test_cancelling_the_run_cancels_its_items(db_session: AsyncSession) -> None:
    world = await make_world(db_session, each(), "each")
    run = await world.run(inputs={"names": NAMES})
    await world.claim(run.id, "each[0]")
    await runs.cancel_run(world.sm, world.settings, run_id=run.id, account_id=world.owner, now=NOW)
    assert set(await statuses(world, run.id)) == {"cancelled"}, "every item stops"
    await world.verified(run.id)


async def test_items_that_are_not_a_list_fail_the_step(db_session: AsyncSession) -> None:
    world = await make_world(db_session, each(), "each")
    run = await world.run(inputs={"names": "Acme"})
    failed = await world.get(run.id)
    assert failed.status == "failed", f"{failed}"
    assert (await world.steps(run.id))["each"].error_message == "The items are not a list"


CHILD: dict[str, Any] = {
    "a": {"kind": "agent", "instructions": "Child", "next": "f"},
    "f": {"kind": "finish", "output": "${{ {'got': inputs.x} }}"},
}


def caller(child: uuid.UUID) -> dict[str, Any]:
    return {
        "call": {
            "kind": "workflow",
            "workflow": str(child),
            "inputs": {"x": "${{ inputs.x }}"},
            "next": "f",
        },
        "f": {"kind": "finish", "output": "${{ steps.call.output }}"},
    }


async def call_world(db_session: AsyncSession) -> tuple[World, uuid.UUID]:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    child = await world.add_workflow(CHILD, "a")
    world.workflow_id = await world.add_workflow(caller(child), "call")
    return world, child


async def run_call(world: World, run_id: uuid.UUID) -> uuid.UUID:
    claimed = await world.claim(run_id, "call")
    executor = WorkflowStepExecutor(world.sm, world.settings, clock=lambda: NOW)
    await runs.execute(world.sm, world.settings, {"workflow": executor}, claimed, clock=lambda: NOW)
    step = (await world.steps(run_id))["call"]
    assert (step.status, step.waiting_reason) == ("waiting", "event"), "the parent waits"
    async with world.sm() as s:
        child = await workflow_runs.latest_child(s, step.id)
    assert child is not None and child.parent_run_id == run_id, "the child links to its parent"
    return child.id


async def test_a_workflow_step_waits_on_its_child_and_takes_its_output(
    db_session: AsyncSession,
) -> None:
    world, _ = await call_world(db_session)
    run = await world.run(inputs={"x": 7})
    child_id = await run_call(world, run.id)
    await world.execute(await world.claim(child_id, "a"), engine.Succeeded())
    assert (await world.get(child_id)).status == "succeeded"
    assert await runs.sync_children(world.sm, world.settings, now=NOW) == 1
    done = await world.get(run.id)
    assert done.status == "succeeded", f"{done}"
    assert (await world.steps(run.id))["f"].output == {"got": 7}, "the child's output"
    assert "wait.decided" in await world.verified(run.id)


async def test_a_workflow_step_takes_the_files_its_childs_finish_posts(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    deliver = {"to": "owner", "files": "${{ steps.a.files }}"}
    child = await world.add_workflow(CHILD | {"f": {"kind": "finish", "deliver": deliver}}, "a")
    world.workflow_id = await world.add_workflow(caller(child), "call")
    run = await world.run(inputs={"x": 7})
    child_id = await run_call(world, run.id)
    ref: dict[str, Any] = {"file_id": "file_1", "filename": "tour.md"}
    await world.execute(await world.claim(child_id, "a"), engine.Succeeded(files=(ref,)))
    await runs.sync_children(world.sm, world.settings, now=NOW)
    assert (await world.steps(run.id))["call"].files == [ref], "a later step can attach them"


async def test_a_workflow_step_takes_only_files_its_child_run_holds(
    db_session: AsyncSession,
) -> None:
    """A file ref on the child's Finish that none of the child's steps made is not passed up."""
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    deliver = {"to": "owner", "files": "${{ steps.a.files }}"}
    child = await world.add_workflow(CHILD | {"f": {"kind": "finish", "deliver": deliver}}, "a")
    world.workflow_id = await world.add_workflow(caller(child), "call")
    run = await world.run(inputs={"x": 7})
    child_id = await run_call(world, run.id)
    ref: dict[str, Any] = {"file_id": "file_1", "filename": "tour.md"}
    await world.execute(await world.claim(child_id, "a"), engine.Succeeded(files=(ref,)))
    stray: dict[str, Any] = {"file_id": "not_this_runs"}
    async with world.sm.begin() as s:
        await workflow_runs.save_steps(
            s, tenant_id=world.tenant_id, run_id=child_id, steps={("f", 1): {"files": [ref, stray]}}
        )  # fmt: skip
    await runs.sync_children(world.sm, world.settings, now=NOW)
    assert (await world.steps(run.id))["call"].files == [ref], "only the child's own files"
    async with world.sm() as s:
        warned = await workflow_run_events.list_events(s, run.id, types=[engine.STEP_WARNING])
    assert warned == [], "a Finish warns in its own run about what it listed and left out"


async def test_a_failed_child_fails_the_workflow_step(db_session: AsyncSession) -> None:
    world, _ = await call_world(db_session)
    run = await world.run(inputs={"x": 1})
    child_id = await run_call(world, run.id)
    await world.execute(await world.claim(child_id, "a"), engine.Failed("fatal", "broke"))
    await runs.sync_children(world.sm, world.settings, now=NOW)
    failed = await world.get(run.id)
    assert failed.status == "failed", f"{failed}"
    assert (await world.steps(run.id))["call"].error_class == "agent", "the child's failure"
    assert failed.failure_message == "Run 1 failed at step a: broke", "names run and step"


async def test_a_childs_budget_is_what_its_caller_has_left_and_its_cost_reaches_it(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    child = await world.add_workflow(CHILD, "a")
    spec = caller(child)
    spec["call"]["budget_usd"] = 0.5
    world.workflow_id = await world.add_workflow(spec, "call")
    run = await world.run(inputs={"x": 1})
    child_id = await run_call(world, run.id)
    assert (await world.get(child_id)).budget_usd == Decimal("0.5"), "capped by the call step"
    step = await world.claim(child_id, "a")
    async with world.sm.begin() as s:
        await workflow_runs.add_cost(
            s, run_id=child_id, step_id=step.step.id, cost_usd=Decimal("0.2")
        )
    parent = await world.get(run.id)
    assert parent.cost_usd == Decimal("0.2"), "the child's cost reaches the parent run"
    assert (await world.steps(run.id))["call"].cost_usd == Decimal("0.2"), "and its call step"


async def test_children_running_at_once_share_their_callers_budget(
    db_session: AsyncSession,
) -> None:
    """R1: each child starts with all the caller has left, but once one spends it, no step
    of another starts: `concurrency` cannot multiply the caller's budget."""
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    child = await world.add_workflow(CHILD, "a")
    spec = each() | {"f": {"kind": "finish"}}
    spec["each"]["do"] = {"kind": "workflow", "workflow": str(child), "inputs": {"x": 1}}
    world.workflow_id = await world.add_workflow(spec, "each")
    run = await world.run(inputs={"names": NAMES}, budget_usd=Decimal("1"))
    executor = WorkflowStepExecutor(world.sm, world.settings, clock=lambda: NOW)
    for key in ("each[0]", "each[1]"):
        claimed = await world.claim(run.id, key)
        await runs.execute(
            world.sm, world.settings, {"workflow": executor}, claimed, clock=lambda: NOW
        )
    async with world.sm() as s:
        items = await world.items(run.id)
        kids = [await workflow_runs.latest_child(s, items[f"each[{i}]"].id) for i in (0, 1)]
    first, second = [k.id for k in kids if k is not None]
    step = await world.claim(first, "a")
    async with world.sm.begin() as s:
        await workflow_runs.add_cost(s, run_id=first, step_id=step.step.id, cost_usd=Decimal(1))
    assert (await world.get(second)).budget_usd == Decimal("1"), "it started with all of it"
    await world.execute(await world.claim(second, "a"), engine.Succeeded())
    stopped = (await world.steps(second))["a"]
    assert stopped.status == "failed" and "spent its $1.00 budget" in (
        stopped.error_message or ""
    ), stopped


async def spent_caller(
    db_session: AsyncSession,
    nodes: dict[str, Any],
    start: str,
    settings: Callable[[Settings], Settings] | None = None,
) -> tuple[World, uuid.UUID, uuid.UUID]:
    """A $1 caller whose call step started the child `nodes`; the child has spent nothing."""
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    if settings is not None:
        world.settings = settings(world.settings)
    child = await world.add_workflow(nodes, start)
    world.workflow_id = await world.add_workflow(caller(child), "call")
    run = await world.run(inputs={"x": 1}, budget_usd=Decimal("1"))
    return world, run.id, await run_call(world, run.id)


async def spend_caller(world: World, run_id: uuid.UUID) -> None:
    """The caller spends all of its budget elsewhere, as another branch would."""
    async with world.sm.begin() as s:
        await workflow_runs.add_cost(s, run_id=run_id, step_id=None, cost_usd=Decimal(1))


async def test_a_blocked_childs_recheck_stops_when_its_caller_is_spent(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R1: the recheck of a blocked step reads the chain's budget, as `execute` does."""
    world, parent, child = await spent_caller(db_session, CHILD, "a")

    async def depleted(*_: object, **__: object) -> str:
        return "balance_depleted"

    monkeypatch.setattr(preflight, "spend_gate", depleted)
    await world.execute(await world.claim(child, "a"), engine.Succeeded())
    monkeypatch.undo()
    await spend_caller(world, parent)
    later = NOW + timedelta(minutes=20)
    async with world.sm() as s:
        [wait] = await workflow_runs.due_waits(s, kind="blocked", now=later, limit=5)
    await runs.recheck_blocked(world.sm, world.settings, wait, now=later)
    failed = await world.get(child)
    assert (failed.status, failed.failure_reason) == ("failed", "over_budget"), f"{failed}"


async def test_redrive_of_a_child_is_refused_while_its_caller_is_spent(
    db_session: AsyncSession,
) -> None:
    """R1: a higher budget on the child does not lift the caller's; the message names the one
    that limits."""
    world, parent, child = await spent_caller(db_session, CHILD, "a")
    await world.execute(await world.claim(child, "a"), engine.Failed("fatal", "broke"))
    await spend_caller(world, parent)
    refused = await runs.redrive(
        world.sm,
        world.settings,
        run_id=child,
        account_id=world.owner,
        now=NOW,
        budget_usd=Decimal(5),
    )
    assert isinstance(refused, Refusal) and refused.reason == "over_budget", f"{refused}"
    assert "$1.00 budget" in refused.message, refused.message
    assert (await world.get(child)).status == "failed", "the run stays failed"


async def test_a_called_workflows_private_failure_stays_private_in_the_parent(
    db_session: AsyncSession,
) -> None:
    """A child's personal-memory step failing says only that it failed; its message could
    quote the run-as person's private data, and the parent shows it to others."""
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    private = CHILD | {"a": CHILD["a"] | {"memory": "personal"}}
    world.workflow_id = await world.add_workflow(
        caller(await world.add_workflow(private, "a")), "call"
    )
    run = await world.run(inputs={"x": 1})
    child_id = await run_call(world, run.id)
    await world.execute(await world.claim(child_id, "a"), engine.Failed("fatal", "secret broke"))
    await runs.sync_children(world.sm, world.settings, now=NOW)
    failed = await world.get(run.id)
    assert failed.failure_message == run_views.PRIVATE_FAILED, f"{failed.failure_message}"


async def test_cancelling_the_parent_cancels_the_child(db_session: AsyncSession) -> None:
    world, _ = await call_world(db_session)
    run = await world.run(inputs={"x": 1})
    child_id = await run_call(world, run.id)
    await runs.cancel_run(world.sm, world.settings, run_id=run.id, account_id=world.owner, now=NOW)
    assert await runs.sync_children(world.sm, world.settings, now=NOW) == 1
    child = await world.get(child_id)
    assert (child.status, child.failure_reason) == ("cancelled", "parent_stopped"), f"{child}"


async def test_calls_stop_past_the_depth_limit(db_session: AsyncSession) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    flow = await world.add_workflow({"f": {"kind": "finish"}}, "f")
    world.workflow_id = await world.add_workflow(caller(flow), "call")
    run = await world.run(
        inputs={"x": 1}, trigger_kind="call", triggered_by={"kind": "call", "depth": 3}
    )
    claimed = await world.claim(run.id, "call")
    executor = WorkflowStepExecutor(world.sm, world.settings, clock=lambda: NOW)
    await runs.execute(world.sm, world.settings, {"workflow": executor}, claimed, clock=lambda: NOW)
    step = (await world.steps(run.id))["call"]
    assert step.status == "failed" and "3 deep" in (step.error_message or ""), f"{step}"


async def test_items_cancelled_by_too_many_failures_close_their_asks(
    db_session: AsyncSession,
) -> None:
    """The For each fails over to `on_error` and the run goes on; an item that was waiting
    on an ask closes it, so no one answers it and it never comes due."""
    nodes = each() | {"after": {"kind": "agent", "instructions": "Tidy up", "next": "f"}}
    nodes["each"] |= {"on_error": "after"}
    world = await make_world(db_session, nodes, "each")
    run = await world.run(inputs={"names": NAMES})
    claimed = await world.claim(run.id, "each[0]")

    async def ask(work: runs.StepWork) -> runs.Park:
        return runs.Park("approval", addressees=("owner",), expires_at=NOW + timedelta(days=1))

    await runs.execute(world.sm, world.settings, {"agent": ask}, claimed, clock=lambda: NOW)
    await world.execute(await world.claim(run.id, "each[1]"), engine.Failed("agent", "no"))
    assert (await world.get(run.id)).status == "running", "the run goes on past the For each"
    async with world.sm() as s:
        asked = await workflow_waits.waits_of_step(s, claimed.step.id)
    assert [w.status for w in asked] == ["cancelled"], f"the item's ask closes: {asked}"
