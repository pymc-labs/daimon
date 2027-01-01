"""For each items and Workflow node child runs, against the database."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import timedelta
from decimal import Decimal
from typing import Any, cast

import pytest
from daimon.core._models import Workflow, WorkflowWait
from daimon.core.config import Settings
from daimon.core.stores import tenants, workflow_run_events, workflow_runs, workflow_waits
from daimon.core.workflows import chat_cards, engine, inbox, preflight, run_views, runs, waits
from daimon.core.workflows.access import Who
from daimon.core.workflows.call_step import WorkflowStepExecutor
from daimon.core.workflows.preflight import Refusal
from daimon.core.workflows.service import Env
from daimon.testing.factories import make_account
from daimon.testing.workflows import NOW, World, make_world
from sqlalchemy import update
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


async def test_a_for_each_counts_its_items_once_toward_the_runs_output_cap(
    db_session: AsyncSession,
) -> None:
    nodes = each() | {"a": {"kind": "agent", "instructions": "Sum up", "next": "f"}}
    nodes["each"]["next"] = "a"
    world = await make_world(db_session, nodes, "each")
    # Two 8-byte items and a 10-byte result fit; counting the gathered 20 bytes too would not.
    capped = world.settings.workflows.model_copy(update={"run_output_max_bytes": 31})
    world.settings = world.settings.model_copy(update={"workflows": capped})
    run = await world.run(inputs={"names": NAMES[:2]})
    for i in range(2):
        await world.execute(await world.claim(run.id, f"each[{i}]"), engine.Succeeded({"n": i}))
    await world.execute(await world.claim(run.id, "a"), engine.Succeeded({"t": "x"}))
    assert (await world.steps(run.id))["a"].status == "succeeded"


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


def each_of_state() -> dict[str, Any]:
    """A For each, one item at a time, whose list the workflow's saved state holds."""
    nodes = each(concurrency=1)
    nodes["each"]["items"] = "${{ workflow.state.names }}"
    return nodes


async def set_state(world: World, **state: Any) -> None:
    async with world.sm.begin() as s:
        await s.execute(
            update(Workflow).where(Workflow.id == world.workflow_id).values(state=state)
        )


async def work_items(world: World, run_id: uuid.UUID, *failing: str) -> list[Any]:
    """Run every item as it becomes ready; the items in the order they ran."""
    ran: list[Any] = []
    while ready := [k for k, i in (await world.items(run_id)).items() if i.status == "ready"]:
        claimed = await world.claim(run_id, ready[0])
        assert claimed.step.inputs is not None
        item = claimed.step.inputs["item"]
        ran.append(item)
        outcome = (
            engine.Failed("agent", "no") if item in failing else engine.Succeeded({"name": item})
        )
        await world.execute(claimed, outcome)
    return ran


async def retry(world: World, run_id: uuid.UUID) -> None:
    redriven = await runs.redrive(
        world.sm, world.settings, run_id=run_id, account_id=world.owner, now=NOW
    )
    assert not isinstance(redriven, Refusal), f"{redriven}"


async def item_values(world: World, run_id: uuid.UUID) -> dict[str, Any]:
    return {k: i.inputs and i.inputs["item"] for k, i in (await world.items(run_id)).items()}


async def starts(world: World, run_id: uuid.UUID, key: str = "each") -> list[dict[str, Any]]:
    """The data of each start of the For each."""
    async with world.sm() as s:
        events = await workflow_run_events.list_events(s, run_id, types=["step.started"])
    return [dict(e.data) for e in events if e.step_key == key]


async def test_redrive_keeps_the_items_when_the_list_shifted(db_session: AsyncSession) -> None:
    world = await make_world(db_session, each_of_state(), "each")
    await set_state(world, names=["A", "B", "C"])
    run = await world.run()
    assert await work_items(world, run.id, "B") == ["A", "B"], "B's failure stops the rest"
    await set_state(world, names=["B", "C", "D"])
    await retry(world, run.id)
    assert await work_items(world, run.id) == ["B", "C"], "what had not succeeded, and not D"
    steps = await world.steps(run.id)
    assert steps["f"].output == [{"name": n} for n in "ABC"], "each item once, in item order"
    await world.verified(run.id)


async def test_redrive_runs_no_item_added_since(db_session: AsyncSession) -> None:
    world = await make_world(db_session, each_of_state(), "each")
    await set_state(world, names=["A", "B"])
    run = await world.run()
    await work_items(world, run.id, "A")
    await set_state(world, names=["A", "B", "C"])
    await retry(world, run.id)
    assert await work_items(world, run.id) == ["A", "B"], "C is for the next run"
    assert [s["total"] for s in await starts(world, run.id)] == [2, 2], "progress keeps its total"
    assert (await world.get(run.id)).status == "succeeded"


@pytest.mark.parametrize(
    "state",
    [{"names": ["A"]}, {"names": []}, {}, {"names": 7}],
    ids=["shorter", "empty", "source gone", "not a list"],
)
async def test_redrive_finishes_its_items_whatever_the_list_became(
    db_session: AsyncSession, state: dict[str, Any]
) -> None:
    world = await make_world(db_session, each_of_state(), "each")
    await set_state(world, names=["A", "B", "C"])
    run = await world.run()
    await work_items(world, run.id, "B")
    await set_state(world, **state)
    await retry(world, run.id)
    assert await work_items(world, run.id) == ["B", "C"], "what had not succeeded runs"
    assert [s["total"] for s in await starts(world, run.id)] == [3, 3], "of the same three"
    assert (await world.get(run.id)).status == "succeeded"


async def test_redrive_keeps_the_items_a_failed_sibling_cancelled(
    db_session: AsyncSession,
) -> None:
    nodes = each_of_state() | {
        "fan": {"kind": "transform", "set": {"x": 1}, "next": ["each", "p"]},
        "p": {"kind": "agent", "instructions": "Check", "next": "f"},
    }
    world = await make_world(db_session, nodes, "fan")
    await set_state(world, names=["A", "B", "C"])
    run = await world.run()
    await world.execute(await world.claim(run.id, "each[0]"), engine.Succeeded({"name": "A"}))
    await world.claim(run.id, "each[1]")
    await world.execute(await world.claim(run.id, "p"), engine.Failed("agent", "no"))
    assert (await world.steps(run.id))["each"].status == "cancelled"
    assert await statuses(world, run.id) == ["succeeded", "cancelled", "cancelled"]
    await set_state(world, names=["B", "C", "D"])
    await retry(world, run.id)
    await world.execute(await world.claim(run.id, "p"), engine.Succeeded())
    assert await work_items(world, run.id) == ["B", "C"]
    assert (await world.steps(run.id))["f"].output == [{"name": n} for n in "ABC"]


async def test_redrive_keeps_the_items_of_a_for_each_at_a_join(db_session: AsyncSession) -> None:
    nodes = each_of_state() | {
        "fan": {"kind": "transform", "set": {"x": 1}, "next": ["p", "q"]},
        "p": {"kind": "agent", "instructions": "Check", "next": "each"},
        "q": {"kind": "agent", "instructions": "Check", "next": "each"},
    }
    world = await make_world(db_session, nodes, "fan")
    await set_state(world, names=["A", "B", "C"])
    run = await world.run()
    for key in ("p", "q"):
        await world.execute(await world.claim(run.id, key), engine.Succeeded())
    assert await work_items(world, run.id, "B") == ["A", "B"]
    await set_state(world, names=["B", "C", "D"])
    await retry(world, run.id)
    assert await work_items(world, run.id) == ["B", "C"]
    steps = await world.steps(run.id)
    assert "each#2" not in steps, "the same visit goes on"
    assert steps["f"].output == [{"name": n} for n in "ABC"]


async def test_redrive_runs_items_over_a_limit_lowered_since(db_session: AsyncSession) -> None:
    world = await make_world(db_session, each_of_state(), "each")
    await set_state(world, names=["A", "B", "C"])
    run = await world.run()
    await work_items(world, run.id, "B")
    lowered = world.settings.workflows.model_copy(update={"max_items": 1})
    world.settings = world.settings.model_copy(update={"workflows": lowered})
    await retry(world, run.id)
    assert await work_items(world, run.id) == ["B", "C"]
    assert (await world.get(run.id)).status == "succeeded"


async def test_redrive_runs_items_read_from_a_step_it_reopens_too(
    db_session: AsyncSession,
) -> None:
    """`p` failed into the For each, so a retry runs both, and `p` has no result meanwhile."""
    nodes = each_of_state() | {
        "p": {"kind": "agent", "instructions": "Check", "next": "f", "on_error": "each"}
    }
    nodes["each"]["items"] = "${{ steps.p.status == 'failed' ? ['A', 'B'] : [] }}"
    world = await make_world(db_session, nodes, "p")
    run = await world.run()
    await world.execute(await world.claim(run.id, "p"), engine.Failed("agent", "no"))
    assert await work_items(world, run.id, "B") == ["A", "B"]
    await retry(world, run.id)
    assert (await world.steps(run.id))["p"].status == "ready", "the retry reopens p"
    assert await work_items(world, run.id) == ["B"]
    assert (await world.steps(run.id))["each"].output == [{"name": "A"}, {"name": "B"}]


@pytest.mark.parametrize("state", [{}, {"names": "Acme"}], ids=["no list", "not a list"])
async def test_redrive_builds_a_list_that_never_was(
    db_session: AsyncSession, state: dict[str, Any]
) -> None:
    world = await make_world(db_session, each_of_state(), "each")
    await set_state(world, **state)
    run = await world.run()
    assert (await world.get(run.id)).status == "failed"
    assert await world.items(run.id) == {}, "nothing fanned out"
    await set_state(world, names=["A", "B"])
    await retry(world, run.id)
    assert await work_items(world, run.id) == ["A", "B"], "the corrected list runs"
    assert (await starts(world, run.id))[-1] == {"attempt": 2, "total": 2}
    assert (await world.get(run.id)).status == "succeeded"


async def test_each_visit_of_a_loop_fixes_its_own_items(db_session: AsyncSession) -> None:
    nodes = each_of_state()
    nodes["each"] |= {"next": "again", "max_visits": 3}
    nodes["again"] = {
        "kind": "branch",
        "cases": [{"when": "${{ workflow.state.again }}", "to": "each"}],
        "else": "f",
    }
    world = await make_world(db_session, nodes, "each")
    await set_state(world, names=["A"], again=True)
    run = await world.run()
    await set_state(world, names=["B", "C"], again=True)
    await world.execute(await world.claim(run.id, "each[0]"), engine.Succeeded({"name": "A"}))
    values = {"each[0]": "A", "each#2[0]": "B", "each#2[1]": "C"}
    assert await item_values(world, run.id) == values, "the second visit builds the list again"
    items = await world.items(run.id)
    assert len({i.lane for i in items.values()}) == 3, "every item has a lane of its own"
    await set_state(world, names=["X", "Y"], again=False)
    await work_items(world, run.id, "B")
    await retry(world, run.id)
    assert await item_values(world, run.id) == values, "a retry keeps its own visit's items"
    assert await work_items(world, run.id) == ["B", "C"]
    assert (await world.get(run.id)).status == "succeeded"


async def test_a_fork_builds_the_list_again_and_a_redrive_does_not(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, each_of_state(), "each")
    await set_state(world, names=["A", "B"])
    run = await world.run()
    await work_items(world, run.id, "B")
    await set_state(world, names=["A", "C"])
    await retry(world, run.id)
    assert await work_items(world, run.id, "B") == ["B"], "the retry runs its own item again"
    fork = await world.run(fork_of=(run.id, "each"))
    assert await work_items(world, fork.id) == ["A", "C"], "the new list, A included"
    assert (await world.steps(fork.id))["f"].output == [{"name": "A"}, {"name": "C"}]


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


def ask_each(**ask: Any) -> dict[str, Any]:
    """Ask each release's two people to sign off; `ask` changes the item's approval."""
    do = {
        "kind": "approval",
        "approvers": ["${{ item.a }}", "${{ item.b }}"],
        "min_approvals": 2,
        "show": "Sign off on ${{ item.name }}?",
        **ask,
    }
    return {
        "ask": {"kind": "for_each", "items": "${{ inputs.releases }}", "do": do, "concurrency": 50}
        | {"next": "f"},
        "f": {"kind": "finish", "output": "${{ steps.ask.output }}"},
    }


async def people(db_session: AsyncSession, world: World, n: int) -> list[uuid.UUID]:
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    made = [(await make_account(db_session, tenant=tenant)).id for _ in range(n)]
    await db_session.commit()
    return made


async def answer(
    world: World, who: uuid.UUID, wait_id: uuid.UUID, route: str, days: int = 0, **kw: Any
) -> waits.Decided:
    return await waits.decide_wait(
        world.sm,
        world.settings,
        Who(world.tenant_id, who),
        wait_id,
        waits.Answer(route=route, **kw),
        via="web",
        now=NOW + timedelta(days=days),
    )


async def test_each_item_asks_its_own_people_and_their_answers_are_the_output(
    db_session: AsyncSession,
) -> None:
    """Items park on their own and settle days apart; a reject is an item's answer."""
    world = await make_world(db_session, ask_each(), "ask")
    a1, b1, a2, b2 = await people(db_session, world, 4)
    releases = [
        {"a": str(a1), "b": str(b1), "name": "v1.2"},
        {"a": str(a2), "b": str(b2), "name": "v1.3"},
    ]
    run = await world.run(inputs={"releases": releases})
    first, second = await world.park(run.id, "ask[0]"), await world.park(run.id, "ask[1]")
    async with world.sm() as s:
        wait = await workflow_waits.get_wait(s, first)
    assert wait is not None and set(wait.addressees) == {str(a1), str(b1)}, "the item's people"
    assert (wait.shown or {})["show"] == "Sign off on v1.2?", "templates see the item"
    async with world.sm() as s:
        shown = await run_views.step_detail(s, run, "ask[0]", None, now=NOW)
    assert shown is not None and shown.input == {"show": "Sign off on v1.2?"}, "asked"
    async with world.sm.begin() as s:
        await s.execute(
            update(WorkflowWait)
            .where(WorkflowWait.id == first)
            .values(shown=(wait.shown or {}) | {"show": "As sent"})
        )
        shown = await run_views.step_detail(s, run, "ask[0]", None, now=NOW)
    assert shown is not None and shown.input == {"show": "As sent"}, (
        "the text sent, not re-rendered"
    )
    detail = await inbox.item(Env(world.sm, world.settings, Who(world.tenant_id, a1), NOW), first)
    assert (detail.step, [r.name for r in detail.routes]) == ("ask[0]", ["reject", "approve"])

    assert (await answer(world, a1, first, "approve")).status == "counted", "one of two"
    await answer(world, b2, second, "reject", comment="Not ready")
    items = await world.items(run.id)
    assert [items[k].status for k in ("ask[0]", "ask[1]")] == ["waiting", "succeeded"], items
    async with world.sm() as s:
        settled = await workflow_run_events.list_events(s, run.id, types=["step.succeeded"])
    by = {e.step_key: e.actor for e in settled}
    assert by.get("ask[1]") == runs.account_actor(b2), f"the answer is the person's: {by}"
    assert (await answer(world, b1, first, "approve", days=10)).status == "decided"

    done = await world.get(run.id)
    output = (await world.steps(run.id))["f"].output
    assert done.status == "succeeded" and isinstance(output, list), f"{done}"
    answers = cast(list[dict[str, Any]], output)
    assert [(o["route"], o["by"]) for o in answers] == [("approve", str(b1)), ("reject", str(b2))]
    with pytest.raises(waits.WaitGone, match="already answered"):
        await answer(world, a2, second, "approve", days=11)


async def test_an_item_reminds_then_times_out_to_its_answer(db_session: AsyncSession) -> None:
    timeout = {"after": "5d", "route": "no"}
    choice = {"answer": "choice", "options": ["no", "yes"], "timeout": timeout}
    world = await make_world(db_session, ask_each(**choice, remind_every="2d"), "ask")
    a, b = await people(db_session, world, 2)
    run = await world.run(inputs={"releases": [{"a": str(a), "b": str(b), "name": "v1.2"}]})
    wait_id = await world.park(run.id, "ask[0]")
    for days in (2, 5):
        async with world.sm() as s:
            [due] = await workflow_runs.due_waits(
                s, kind="approval", now=NOW + timedelta(days=days), limit=10
            )
        await waits.on_due(world.sm, world.settings, due, now=NOW + timedelta(days=days))
    output = (await world.steps(run.id))["f"].output
    assert isinstance(output, list) and output[0]["route"] == "no", (
        f"the timeout's answer: {output}"
    )
    types = await world.verified(run.id)
    assert "wait.reminded" in types and "wait.timed_out" in types, types
    with pytest.raises(waits.WaitGone, match="closed"):
        await answer(world, a, wait_id, "yes", days=6)


async def test_an_item_timing_out_to_fail_ends_the_run_and_closes_the_other_asks(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, ask_each(timeout={"after": "1d", "route": "fail"}), "ask")
    a1, b1, a2, b2 = await people(db_session, world, 4)
    releases = [
        {"a": str(a1), "b": str(b1), "name": "1"},
        {"a": str(a2), "b": str(b2), "name": "2"},
    ]
    run = await world.run(inputs={"releases": releases})
    await world.park(run.id, "ask[0]")
    later = await world.park(run.id, "ask[1]", NOW + timedelta(hours=1))
    async with world.sm() as s:
        [due, _] = await workflow_runs.due_waits(
            s, kind="approval", now=NOW + timedelta(hours=25), limit=10
        )
    await waits.on_due(world.sm, world.settings, due, now=NOW + timedelta(days=1))
    failed = await world.get(run.id)
    assert failed.status == "failed" and "No one answered in time" in str(failed.failure_message)
    with pytest.raises(waits.WaitGone, match="This request is closed"):
        await answer(world, a2, later, "approve", days=2)


async def test_a_run_whose_items_wait_on_people_reads_waiting_with_who_answered(
    db_session: AsyncSession,
) -> None:
    """Items that only wait make the run wait; the run page, card and inbox count answers."""
    world = await make_world(db_session, ask_each(), "ask")
    a1, b1, a2, b2 = await people(db_session, world, 4)
    releases = [
        {"a": str(a1), "b": str(b1), "name": "v1.2"},
        {"a": str(a2), "b": str(b2), "name": "v1.3"},
    ]
    run = await world.run(inputs={"releases": releases})
    first, second = await world.park(run.id, "ask[0]"), await world.park(run.id, "ask[1]")
    waiting = await world.get(run.id)
    assert (waiting.status, waiting.waiting_reason) == ("waiting", "approval"), f"{waiting}"
    detail = await inbox.item(Env(world.sm, world.settings, Who(world.tenant_id, a1), NOW), first)
    assert (detail.title, detail.step_title) == ("Sign off on v1.2?", "Ask"), detail

    await answer(world, a1, first, "approve", days=1)
    await answer(world, b2, second, "reject", days=2, comment="Away")
    async with world.sm() as s:
        view = await run_views.detail(s, await world.get(run.id), "Sign-offs")
    step = next(x for x in view.steps if x.key == "ask")
    assert step.status == "waiting" and step.progress == {
        "total": 2, "done": 1, "answered": 1, "waiting": 1, "timed_out": 0, "people": 1,
    }, f"one item answered, one waits on Bo alone: {step}"  # fmt: skip
    item = next(x for x in view.steps if x.key == "ask[0]")
    assert item.wait and [a.decision for a in item.wait.answers] == ["approve"], item.wait
    assert view.waiting_on == 1, "the summary counts the people still to answer"
    facts = chat_cards.run_card(view, None).facts
    want = {
        "⏸️ Ask (1 of 2 done), 1 declined",
        "Answered: 1 of 2",
        "Waiting on: 1 person",
        "Then: F",
    }
    assert want <= set(facts), f"the card counts the asks and says what is next: {facts}"
    assert len([f for f in facts if "Ask" in f]) == 2, f"items stay off the card: {facts}"


async def test_an_item_declined_or_timed_out_reads_as_its_answer_on_every_path(
    db_session: AsyncSession,
) -> None:
    """An item's answer is its output, so its step succeeds; it must not read as a success."""
    world = await make_world(
        db_session, ask_each(timeout={"after": "1d", "route": "reject"}), "ask"
    )
    a1, b1, a2, b2, a3, b3 = await people(db_session, world, 6)
    releases = [
        {"a": str(a1), "b": str(b1), "name": "v1.2"},
        {"a": str(a2), "b": str(b2), "name": "v1.3"},
        {"a": str(a3), "b": str(b3), "name": "Ed and Flo"},
    ]
    run = await world.run(inputs={"releases": releases})
    first, second = await world.park(run.id, "ask[0]"), await world.park(run.id, "ask[1]")
    await world.park(run.id, "ask[2]")
    await answer(world, a1, first, "approve")
    await answer(world, b1, first, "approve")
    await answer(world, b2, second, "reject", comment="Away")
    async with world.sm() as s:
        [due] = await workflow_runs.due_waits(
            s, kind="approval", now=NOW + timedelta(days=2), limit=10
        )
    await waits.on_due(world.sm, world.settings, due, now=NOW + timedelta(days=2))
    async with world.sm() as s:
        view = await run_views.detail(s, await world.get(run.id), "Sign-offs")
    items = [x for x in view.steps if x.item]
    assert [x.status for x in items] == ["succeeded"] * 3, "each item's step succeeded"
    assert [x.answer and x.answer.label for x in items] == ["Approved", "Declined", "Timed out"]
    assert [x.answer and x.answer.kind for x in items] == ["approved", "declined", "timed_out"]
    ask = next(x for x in view.steps if x.key == "ask")
    assert ask.answer is None, "only an item has an answer"
    card = chat_cards.run_card(view, None).facts
    assert "✅ Ask (3 of 3 done), 1 approved, 1 declined, 1 timed out" in card, card


def _item(decision: str | None) -> run_views.StepRun:
    wait = run_views.RunWait(
        id="w",
        kind="approval",
        status="completed",
        addressees=[],
        opened_at="",
        expires_at=None,
        decision=decision,
    )
    return run_views.StepRun(
        key="ask[0]",
        node="ask",
        visit=1,
        item={"index": 0, "label": "Ann"},
        status="succeeded",
        wait=wait,
    )


def _each(do: dict[str, object]) -> dict[str, object]:
    return {"nodes": {"ask": {"kind": "for_each", "do": do}}}


def test_an_item_that_chose_an_option_reads_as_its_button() -> None:
    spec = _each({"kind": "approval"})
    item = _item("needs_changes")
    item.answer = run_views.item_answer(item, spec)
    assert item.answer == run_views.StepAnswer(kind="chose", label="Needs changes")
    assert run_views.answer_tally([item], "ask") == ["1 chose Needs changes"]
    other = _item("otherwise")
    assert run_views.item_answer(other, spec) == run_views.StepAnswer(
        kind="answered", label="Replied"
    )
    other.status = "failed"
    assert run_views.item_answer(other, spec) is None, "a failed item is plainly failed"


def test_an_agent_item_that_asked_or_was_reviewed_has_no_answer() -> None:
    """Its question or review is part of its work; it succeeded, whatever was decided."""
    for do in ({"kind": "agent", "can_ask": True}, {"kind": "agent", "review": ["owner"]}):
        for decision in ("answer", "reject"):
            assert run_views.item_answer(_item(decision), _each(do)) is None, (do, decision)


def test_a_for_each_counts_done_only_where_items_ask() -> None:
    assert run_views.progress_words({"done": 8, "total": 12, "answered": 7}) == "8 of 12 done"
    assert run_views.progress_words({"done": 5, "total": 12}) == "5 of 12"
