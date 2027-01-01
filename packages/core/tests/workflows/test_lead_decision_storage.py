"""A mail decision's workflow records contain no text from the mail."""

from __future__ import annotations

import ast
from collections import Counter
from pathlib import Path
from typing import Literal, cast

import pytest
import yaml
from anthropic.types.beta.sessions.beta_managed_agents_text_block import BetaManagedAgentsTextBlock
from daimon.core.lead_intake_execution import (
    DECIDE_TOOL,
    READ_SOURCE_TOOL,
    RESEARCH_SUBJECT_TOOL,
    SET_RESEARCH_TOOL,
)
from daimon.core.stores import workflow_runs
from daimon.core.stores.workflow_run_events import list_events
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.state import ToolUseBlock, TurnState
from daimon.core.workflows import agent_step, engine, mail_step_storage, run_views, runs, step_tools
from daimon.core.workflows.preflight import Refusal
from daimon.core.workflows.spec import containment, is_content_free, parse_spec
from daimon.core.workflows.step_errors import Restart
from daimon.testing.workflows import NOW, World, make_world
from pydantic import JsonValue
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

_ROOT = Path(__file__).resolve().parents[4]


async def test_rechecked_blocked_mail_decision_keeps_a_fixed_failure(
    db_session: AsyncSession,
) -> None:
    from datetime import timedelta

    node = {
        "a": {
            "kind": "agent",
            "instructions": "Decide this mail",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
        }
    }
    world = await make_world(db_session, node, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    await runs._block(  # pyright: ignore[reportPrivateUsage]
        world.sm,
        world.settings,
        claimed,
        Refusal("balance_depleted", mail_step_storage.FIXED_FAILURE),
        now=NOW,
    )
    later = NOW + timedelta(minutes=20)
    async with world.sm() as session:
        [wait] = await workflow_runs.due_waits(session, kind="blocked", now=later, limit=5)
    off = world.settings.model_copy(update={"features": {"workflows": "off"}})
    await runs.recheck_blocked(world.sm, off, wait, now=later)
    step = (await world.steps(run.id))["a"]
    assert step.status == "failed" and step.error_message == mail_step_storage.FIXED_FAILURE
    assert (
        step.error_class == "gate" and (await world.get(run.id)).failure_reason == "workflows_off"
    )
    await world.verified(run.id)


async def test_reclaimed_deciding_step_keeps_the_unknown_outcome_class_and_fixed_text(
    db_session: AsyncSession,
) -> None:
    from datetime import timedelta

    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "Decide this mail",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
        }
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    async with world.sm.begin() as session:
        await workflow_runs.mark_send_intent(session, step_id=claimed.step.id, now=NOW)
    await runs.reclaim(
        world.sm, world.settings, step_id=claimed.step.id, now=NOW + timedelta(minutes=10)
    )
    step = (await world.steps(run.id))["a"]
    assert step.error_class == "unknown" and step.error_message == mail_step_storage.FIXED_FAILURE
    await world.verified(run.id)


# Every tracked store call not on its explicit read list, every ledger append,
# and every direct SQL write surface in the step path is reviewed below. An
# unknown new store method is treated as a writer until this inventory changes.
_READ_METHODS = {
    "workflow_runs": frozenset(
        [
            "active_run_ids",
            "chain_budget",
            "count_active_runs",
            "files_before",
            "finished_runs_before",
            "get_attempt",
            "get_lane",
            "get_run",
            "get_step",
            "lane_busy",
            "last_succeeded",
            "latest_child",
            "list_attempts",
            "list_items",
            "list_steps",
            "live_grants",
            "lock_step",
            "orphaned_children",
            "output_bytes",
            "parents_of_ended_children",
            "run_of_step",
            "running_attempt",
            "tenants_with_finished_runs",
        ]
    ),
    "workflow_proposals": frozenset({"proposals_of"}),
    "workflow_waits": frozenset({"waits_by_id"}),
    "workflow_deliveries": frozenset({"post_of_step", "settled_post_steps"}),
    "workflow_triggers": frozenset({"event_triggers_for"}),
    "workflows": frozenset({"get_version", "get_workflow"}),
    "asks": frozenset(),
    "delivery": frozenset(),
}

# Boundary writers: _Activity saves fixed calls and notes; _event fixes the
# brief; _record fixes the decision result; settle fixes the outcome before
# _apply, _settle_item or retry writes it. Other entries carry only ids, fixed
# status/reason codes, prior step data, or run metadata. A deciding step cannot
# reach other_asker, work_decider.stop or complete's rejection path: its decider
# permits only read_source and decide, and the decision tool ends it directly.
_WRITES = Counter(
    """agent_step.py|other_asker:ask|workflow_runs.mark_send_intent
agent_step.py|other_asker:ask|workflow_runs.mark_send_intent
agent_step.py|other_asker:ask|workflow_proposals.add_proposal
agent_step.py|other_asker:ask|workflow_proposals.claim_send
agent_step.py|proposer:propose|workflow_proposals.add_proposal
agent_step.py|work_decider:stop|append_events
agent_step.py|_Activity:_save|workflow_runs.save_call
agent_step.py|_Activity:_save|workflow_runs.add_activity
agent_step.py|_Activity:_save|append_events
agent_step.py|AgentStepExecutor:_run:on_session|workflow_runs.set_attempt_session
agent_step.py|AgentStepExecutor:_run:on_session|workflow_runs.put_lane
agent_step.py|AgentStepExecutor:_run|workflow_proposals.drop_unanswered
agent_step.py|AgentStepExecutor:_always|asks.queue_updates
agent_step.py|AgentStepExecutor:_before|workflow_runs.save_files_before
agent_step.py|AgentStepExecutor:_before:take|workflow_runs.save_files_before
agent_step.py|AgentStepExecutor:_close_lane|workflow_runs.put_lane
agent_step.py|AgentStepExecutor:_event|append_events
step_tools.py|_record|append_events
step_tools.py|warn_held_tool_refused|append_events
step_tools.py|complete|append_events
runs.py|_apply|workflow_runs.save_steps
runs.py|_apply|workflows.merge_state
runs.py|_apply|asks.queue_updates
runs.py|_apply|workflow_runs.update_run
runs.py|_apply|workflow_runs.finish_attempt
runs.py|_apply|workflow_runs.update_run
runs.py|_apply|workflow_runs.close_waits
runs.py|_apply|workflow_runs.update_run
runs.py|_apply|append_events
runs.py|_close_asks|workflow_runs.close_waits
runs.py|_close_asks|asks.queue_updates
runs.py|_cancel_items|workflow_runs.save_items
runs.py|_cancel_items|workflow_runs.finish_attempt
runs.py|_fan_out|workflow_runs.save_steps
runs.py|_fan_out|workflow_runs.save_items
runs.py|_advance_items|workflow_runs.save_items
runs.py|_settle_item|workflow_runs.save_items
runs.py|_write_step|workflow_runs.save_items
runs.py|_notify|session.execute
runs.py|_queue_posts|delivery.queue_failure_notice
runs.py|_queue_posts|delivery.queue_finish
runs.py|_offer_finished|workflow_triggers.record_event
runs.py|offer_event|workflow_waits.buffer_event
runs.py|start_run|workflow_runs.create_run
runs.py|start_run|workflow_runs.save_steps
runs.py|start_run|append_events
runs.py|_begin|workflow_runs.update_run
runs.py|claim|workflow_runs.claim_step
runs.py|claim|append_events
runs.py|_take_lane|workflow_runs.set_lane
runs.py|send_change|append_events
runs.py|fail_change|append_events
runs.py|_settle_locked|workflow_runs.finish_attempt
runs.py|_park|workflow_runs.finish_attempt
runs.py|_park|workflow_runs.open_wait
runs.py|_park|asks.queue
runs.py|resume|workflow_runs.finish_attempt
runs.py|recheck_blocked|workflow_runs.set_remind_at
runs.py|recheck_blocked|workflow_runs.close_waits
runs.py|recheck_blocked|workflow_runs.close_waits
runs.py|reclaim|workflow_runs.finish_attempt
runs.py|settle_from_child|workflow_runs.finish_attempt
runs.py|settle_from_post|workflow_runs.finish_attempt
runs.py|redrive|workflow_runs.update_run
runs.py|sweep|workflow_runs.delete_runs
runs.py|sweep|workflow_triggers.delete_events_before""".splitlines()
)

# These logs carry only ids, counts, closed reason codes or fixed text. The
# error classifier keeps the event name, class and site without a traceback.
_LOGS = Counter(
    """agent_step.py|session_files|log.warning
agent_step.py|AgentStepExecutor:_run|log.warning
agent_step.py|AgentStepExecutor:_skills|log.warning
agent_step.py|AgentStepExecutor:_skills|log.warning
runs.py|_log_refused|log.warning
runs.py|_apply|log_after_commit
runs.py|_apply|log_after_commit
runs.py|start_run|log.info
runs.py|_begin|log_after_commit
step_errors.py|classify_step_error|log.exception
step_errors.py|classify_step_error|log.warning""".splitlines()
)


def _sites(path: Path, source: str) -> tuple[Counter[str], Counter[str]]:
    writes: Counter[str] = Counter()
    logs: Counter[str] = Counter()

    class Scan(ast.NodeVisitor):
        stack: list[str] = []

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self.stack.append(node.name)
            self.generic_visit(node)
            self.stack.pop()

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            self.stack.append(node.name)
            self.generic_visit(node)
            self.stack.pop()

        def visit_ClassDef(self, node: ast.ClassDef) -> None:
            self.stack.append(node.name)
            self.generic_visit(node)
            self.stack.pop()

        def visit_Call(self, node: ast.Call) -> None:
            call = ast.unparse(node.func)
            key = f"{path.name}|{':'.join(self.stack)}|{call}"
            module, dot, method = call.partition(".")
            if (
                dot and module in _READ_METHODS and method not in _READ_METHODS[module]
            ) or call in {
                "append_events",
                "session.execute",
                "s.execute",
                "session.add",
                "s.add",
                "session.add_all",
                "s.add_all",
            }:
                writes[key] += 1
            if call.startswith("log.") or call == "log_after_commit":
                logs[key] += 1
            self.generic_visit(node)

    Scan().visit(ast.parse(source))
    return writes, logs


def test_every_step_write_and_log_site_is_in_the_storage_inventory() -> None:
    writes: Counter[str] = Counter()
    logs: Counter[str] = Counter()
    paths = [
        _ROOT / "packages/core/daimon/core/workflows" / name
        for name in ("agent_step.py", "step_tools.py", "runs.py", "step_errors.py")
    ]
    for path in paths:
        found_writes, found_logs = _sites(path, path.read_text())
        writes.update(found_writes)
        logs.update(found_logs)
    assert writes == _WRITES
    assert logs == _LOGS
    base, _ = _sites(paths[0], paths[0].read_text())
    for call in (
        "workflow_runs.add_activity",
        "workflow_proposals.add_proposal",
        "workflow_waits.buffer_event",
        "workflow_deliveries.queue_post",
        "workflow_triggers.record_event",
        "workflows.merge_state",
        "asks.queue",
        "delivery.queue_finish",
    ):
        planted, _ = _sites(
            paths[0],
            paths[0].read_text()
            + f"\nasync def planted_write(session):\n    await {call}(session)\n",
        )
        assert planted - base == Counter({f"agent_step.py|planted_write|{call}": 1})


def test_seeded_intake_has_no_downstream_reader_of_decision_output() -> None:
    """The generic readers are expression_context, context_text, fork copies,
    finish output and run views. Only run views display the decision step; the
    seeded downstream path takes its leads from research_due, not from each.
    """
    document = yaml.safe_load((_ROOT / "defaults/workflows/lead_intake.yaml").read_text())
    nodes = document["nodes"]
    deciding = nodes["each"]["do"]
    assert DECIDE_TOOL in deciding["tools"]
    assert deciding.get("output") is None and deciding.get("routes") is None
    assert deciding.get("next") is None
    assert nodes["each"]["next"] == "research_due"
    assert nodes["research_due"]["next"] == "research"
    assert nodes["research"]["items"].count("steps.research_due.output") == 3
    assert DECIDE_TOOL not in step_tools.STEP_TOOLS

    def strings(value: object) -> list[str]:
        if isinstance(value, str):
            return [value]
        if isinstance(value, list):
            return [item for child in cast("list[object]", value) for item in strings(child)]
        if isinstance(value, dict):
            return [
                item
                for child in cast("dict[object, object]", value).values()
                for item in strings(child)
            ]
        return []

    templates = [value for value in strings(document) if "${{" in value]
    assert templates
    assert not any("steps.each" in value for value in templates)


def _nodes(*, decide: bool = True, declared: bool = False) -> dict[str, dict[str, object]]:
    return {
        "a": {
            "kind": "agent",
            "instructions": "Read and decide" if decide else "Research a company",
            "tools": (
                [READ_SOURCE_TOOL, DECIDE_TOOL]
                if decide
                else [RESEARCH_SUBJECT_TOOL, SET_RESEARCH_TOOL]
            ),
            "session": "fresh",
            **({"contained": {"profile": "closed"}} if declared else {}),
        }
    }


@pytest.mark.parametrize("kind", ["research", "apply"])
def test_other_steps_keep_their_record_values_byte_for_byte(kind: str) -> None:
    node = parse_spec(
        cast(
            JsonValue,
            {
                "schema": "daimon.workflow/v1",
                "name": "Synthetic",
                "start": "a",
                "nodes": {
                    "a": (
                        {
                            "kind": "agent",
                            "instructions": "Research",
                            "tools": [RESEARCH_SUBJECT_TOOL, SET_RESEARCH_TOOL],
                            "session": "fresh",
                        }
                        if kind == "research"
                        else {"kind": "action", "tool": "daimon-actions/lead_intake_apply"}
                    )
                },
            },
        )
    ).nodes["a"]
    if kind == "research":
        assert containment(node) and not is_content_free(node)
    value = "mail text"
    recorded: dict[str, JsonValue] = {
        "result": "complete",
        "output": {"mail": value},
        "summary": value,
        "reason": value,
    }
    outcome = engine.Succeeded(output={"mail": value}, summary=value)
    assert mail_step_storage.stored(node, value, "fixed") is value
    assert mail_step_storage.tool(node, value) is value
    assert mail_step_storage.recorded(node, recorded) is recorded
    assert mail_step_storage.outcome(node, outcome) is outcome


async def _workflow_tables_with_marker(world: World, marker: str) -> list[str]:
    # Search all workflow tables, including ones this path does not currently write.
    # The marker is unique to this run, so other fixture rows cannot match it.
    async with world.sm() as session:
        names = await session.scalars(
            text(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = current_schema() AND table_name LIKE 'workflow_%'"
            )
        )
        found: list[str] = []
        for name in names:
            assert isinstance(name, str) and name.isidentifier()
            matched = await session.scalar(
                text(
                    f'SELECT EXISTS (SELECT 1 FROM "{name}" t '
                    "WHERE position(:marker in row_to_json(t)::text) > 0)"
                ),
                {"marker": marker},
            )
            if matched:
                found.append(name)
    return found


async def test_deciding_step_cuts_call_arguments_from_its_first_activity_write(
    db_session: AsyncSession,
) -> None:
    nodes = _nodes()
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    spec = parse_spec(
        cast(
            JsonValue,
            {"schema": "daimon.workflow/v1", "name": "Synthetic", "start": "a", "nodes": nodes},
        )
    )
    work = runs.StepWork(run, claimed.step, spec.nodes["a"], spec, claimed.attempt, {})
    activity = agent_step._Activity(world.sm, work, lambda: NOW, set(), {})  # pyright: ignore[reportPrivateUsage]
    marker = "PRIVATE_MAIL_MARKER_8f12c"
    read = ToolUseBlock(
        kind="tool_use",
        id="read",
        type="agent.mcp_tool_use",
        name="lead_intake_read_source",
        mcp_server_name="daimon-mcp",
        input={"mail": marker},
        status="complete",
    )
    await activity(TurnState(content=[read]))
    async with world.sm() as session:
        shown = await run_views.step_detail(session, run, "a", None, now=NOW)
    assert shown is not None
    assert marker not in shown.model_dump_json()


async def test_deciding_step_cuts_result_before_step_and_hash_chain_write(
    db_session: AsyncSession,
) -> None:
    nodes = _nodes()
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    marker = "PRIVATE_MAIL_MARKER_42cd1"
    await world.execute(claimed, engine.Succeeded(output={"mail": marker}, summary=marker))
    async with world.sm() as session:
        shown = await run_views.step_detail(session, run, "a", None, now=NOW)
        events = await run_views.event_views(session, run)
    assert shown is not None
    assert marker not in shown.model_dump_json()
    assert marker not in str(events)


@pytest.mark.parametrize("declared", [False, True], ids=["old-shape", "declared"])
async def test_every_deciding_step_write_keeps_mail_text_out_of_run_storage(
    db_session: AsyncSession, declared: bool
) -> None:
    nodes = _nodes(declared=declared)
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    spec = parse_spec(
        cast(
            JsonValue,
            {"schema": "daimon.workflow/v1", "name": "Synthetic", "start": "a", "nodes": nodes},
        )
    )
    work = runs.StepWork(run, claimed.step, spec.nodes["a"], spec, claimed.attempt, {})
    activity = agent_step._Activity(world.sm, work, lambda: NOW, set(), {})  # pyright: ignore[reportPrivateUsage]
    marker = "PRIVATE_MAIL_MARKER_21f4a"

    def block(
        call_id: str,
        name: str,
        status: Literal["pending", "complete", "failed"],
        arguments: dict[str, object],
    ) -> ToolUseBlock:
        return ToolUseBlock(
            kind="tool_use",
            id=call_id,
            type="agent.mcp_tool_use",
            name=name,
            mcp_server_name="daimon-mcp",
            input=arguments,
            status=status,
            result_content=[BetaManagedAgentsTextBlock(type="text", text=marker)],
        )

    read = block(
        "read",
        "lead_intake_read_source",
        "complete",
        {
            "subject": marker,
            "sender_name": marker,
            "body": marker,
            "attachment_name": marker,
        },
    )
    decide = block("decide", "lead_intake_decide", "pending", {"reason": marker})
    plan = block(
        "plan", "update_plan", "complete", {"steps": [{"step": marker, "status": "in_progress"}]}
    )
    with capture_logs() as logs:
        for expected, content in enumerate(([read], [read, decide], [read, decide, plan]), 1):
            await activity(TurnState(content=list(content)))
            async with world.sm() as session:
                shown = await run_views.step_detail(session, run, "a", None, now=NOW)
                rows = await workflow_runs.list_activity(session, claimed.step.id)
            assert shown is not None and marker not in shown.model_dump_json()
            assert [row.kind for row in rows] == ["tool"] * expected + (
                ["note"] if expected == 3 else []
            )
            assert all(row.at == NOW for row in rows)
            assert await _workflow_tables_with_marker(world, marker) == []
        await world.execute(
            claimed,
            engine.Succeeded(
                output={"mail": marker},
                route=marker,
                summary=marker,
                files=({"name": marker},),
                posted=(marker,),
                state={"text": marker},
                dropped=(marker,),
            ),
        )
    assert await _workflow_tables_with_marker(world, marker) == []
    assert marker not in str(logs)
    await world.verified(run.id)


async def test_a_refused_mail_decision_keeps_its_reason_out_of_the_step(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, _nodes(), "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    marker = "PRIVATE_MAIL_MARKER_37e9b"
    async with world.sm.begin() as session:
        attempt = await workflow_runs.running_attempt(session, claimed.step.id)
        assert attempt is not None
        grant = await step_tools.grant(
            session,
            attempt_id=attempt.id,
            account_id=world.owner,
            tenant_id=world.tenant_id,
        )
        await step_tools.fail(session, grant, reason=marker, kind="missing_data", now=NOW)
    async with world.sm() as session:
        events = await list_events(session, run.id)
    assert marker not in str(events)
    assert await _workflow_tables_with_marker(world, marker) == []


@pytest.mark.parametrize("decide", [True, False])
async def test_only_the_deciding_step_changes_its_activity(
    db_session: AsyncSession, decide: bool
) -> None:
    nodes = _nodes(decide=decide)
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    spec = parse_spec(
        cast(
            JsonValue,
            {"schema": "daimon.workflow/v1", "name": "Synthetic", "start": "a", "nodes": nodes},
        )
    )
    assert is_content_free(spec.nodes["a"]) is decide
    if not decide:
        assert containment(spec.nodes["a"])
    work = runs.StepWork(run, claimed.step, spec.nodes["a"], spec, claimed.attempt, {})
    activity = agent_step._Activity(world.sm, work, lambda: NOW, set(), {})  # pyright: ignore[reportPrivateUsage]
    marker = "PRIVATE_MAIL_MARKER_6d11c"
    await activity(
        TurnState(
            content=[
                ToolUseBlock(
                    kind="tool_use",
                    id="call",
                    type="agent.mcp_tool_use",
                    name="lead_intake_read_source",
                    mcp_server_name="daimon-mcp",
                    input={"subject": marker},
                    status="complete",
                )
            ]
        )
    )
    async with world.sm() as session:
        shown = await run_views.step_detail(session, run, "a", None, now=NOW)
    assert shown is not None
    assert (marker in shown.model_dump_json()) is not decide


@pytest.mark.parametrize("kind", ["research", "apply"])
async def test_other_intake_steps_keep_their_main_result_and_chain(
    db_session: AsyncSession, kind: str
) -> None:
    node: dict[str, object] = (
        {
            "kind": "agent",
            "instructions": "Research a company",
            "tools": [RESEARCH_SUBJECT_TOOL, SET_RESEARCH_TOOL],
            "session": "fresh",
        }
        if kind == "research"
        else {"kind": "action", "tool": "daimon-actions/lead_intake_apply"}
    )
    if kind == "research":
        spec = parse_spec(
            cast(
                JsonValue,
                {
                    "schema": "daimon.workflow/v1",
                    "name": "Synthetic",
                    "start": "a",
                    "nodes": {"a": node},
                },
            )
        )
        assert containment(spec.nodes["a"]) and not is_content_free(spec.nodes["a"])
    world = await make_world(db_session, {"a": node}, "a")
    run = await world.run(mode="test" if kind == "apply" else "live")
    marker = "PRIVATE_MAIL_MARKER_8ad6e"
    await world.execute(
        await world.claim(run.id, "a"), engine.Succeeded(output={"result": marker}, summary=marker)
    )
    step = (await world.steps(run.id))["a"]
    assert step.output == {"result": marker} and step.summary == marker
    await world.verified(run.id)


@pytest.mark.parametrize(
    ("error", "status", "error_class"),
    [
        (RuntimeError("PRIVATE_MAIL_MARKER_774aa"), "failed", "fatal"),
        (Restart("PRIVATE_MAIL_MARKER_774aa"), "ready", "retryable"),
        (
            AdmissionDenied(
                reason="backend_unsupported",
                cause="session_lost",
                detail="PRIVATE_MAIL_MARKER_774aa",
            ),
            "ready",
            "retryable",
        ),
        (
            AdmissionDenied(
                reason="provider_daily_cap_reached", detail="PRIVATE_MAIL_MARKER_774aa"
            ),
            "waiting",
            "gate",
        ),
    ],
)
async def test_deciding_step_exception_keeps_main_recovery_without_storing_text(
    db_session: AsyncSession, error: Exception, status: str, error_class: str
) -> None:
    world = await make_world(db_session, _nodes(), "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    marker = "PRIVATE_MAIL_MARKER_774aa"

    async def broken(_: runs.StepWork) -> engine.Outcome:
        raise error

    with capture_logs() as logs:
        await runs.execute(world.sm, world.settings, {"agent": broken}, claimed, clock=lambda: NOW)
    step = (await world.steps(run.id))["a"]
    assert step.status == status
    async with world.sm() as session:
        attempts = await workflow_runs.list_attempts(session, step.id)
    assert attempts[-1].error_class == error_class
    assert await _workflow_tables_with_marker(world, marker) == []
    assert marker not in str(logs)
    assert any(log["event"] == "workflow.step.errored" for log in logs)
    await world.verified(run.id)
