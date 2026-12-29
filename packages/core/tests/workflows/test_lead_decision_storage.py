"""A mail decision step keeps no mail text in workflow activity or the run page."""

from __future__ import annotations

import pytest
from anthropic.types.beta.sessions.beta_managed_agents_text_block import BetaManagedAgentsTextBlock
from daimon.core.lead_intake_execution import DECIDE_TOOL, READ_SOURCE_TOOL
from daimon.core.turn.state import ToolUseBlock, TurnState
from daimon.core.workflows import agent_step, engine, run_views, runs
from daimon.core.workflows.spec import parse_spec
from daimon.testing.workflows import NOW, make_world
from sqlalchemy.ext.asyncio import AsyncSession


async def test_mail_decision_writes_no_call_text_before_or_after_completion(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "Read and decide",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
        },
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    spec = parse_spec(
        {"schema": "daimon.workflow/v1", "name": "Synthetic", "start": "a", "nodes": nodes}
    )
    work = runs.StepWork(run, claimed.step, spec.nodes["a"], spec, claimed.attempt, {})
    activity = agent_step._Activity(world.sm, work, lambda: NOW, set(), {})  # pyright: ignore[reportPrivateUsage]
    secret = "CONFIDENTIAL CONTRACT TEXT"

    def block(call_id: str, tool: str, status: str, arguments: dict[str, object]) -> ToolUseBlock:
        return ToolUseBlock(
            kind="tool_use",
            id=call_id,
            type="agent.mcp_tool_use",
            name=tool,
            mcp_server_name="daimon-mcp",
            input=arguments,
            status=status,  # type: ignore[arg-type]
            result_content=[BetaManagedAgentsTextBlock(type="text", text=secret)]
            if status == "complete"
            else None,
        )

    read = block("read", "lead_intake_read_source", "complete", {"mail": "m-1"})
    decide = block(
        "decide", "lead_intake_decide", "pending", {"reason": secret, "held_kind": "legal"}
    )
    await activity(TurnState(content=[read, decide]))
    async with world.sm() as session:
        pending = await run_views.step_detail(session, run, "a", None, now=NOW)
    assert pending is not None and secret not in pending.model_dump_json()
    await activity(
        TurnState(
            content=[
                read,
                block(
                    "decide",
                    "lead_intake_decide",
                    "complete",
                    {"reason": secret, "held_kind": "legal"},
                ),
            ]
        )
    )
    async with world.sm() as session:
        complete = await run_views.step_detail(session, run, "a", None, now=NOW)
    assert complete is not None and secret not in complete.model_dump_json()


async def test_mail_decision_result_is_cut_before_step_and_hash_chain_write(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "Read and decide",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
        },
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    secret = "CONFIDENTIAL CONTRACT TEXT"
    await world.execute(claimed, engine.Succeeded(output={"mail": secret}, summary=secret))
    async with world.sm() as session:
        shown = await run_views.step_detail(session, run, "a", None, now=NOW)
        events = await run_views.event_views(session, run)
    assert shown is not None and secret not in shown.model_dump_json()
    assert secret not in str(events)


async def test_mail_decision_exception_text_is_absent_from_logs_and_failure_rows(
    db_session: AsyncSession, caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "Read and decide",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
        },
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    secret = "CONFIDENTIAL CONTRACT TEXT"

    async def broken(_: runs.StepWork) -> engine.Outcome:
        raise RuntimeError(secret)

    await runs.execute(world.sm, world.settings, {"agent": broken}, claimed, clock=lambda: NOW)
    async with world.sm() as session:
        shown = await run_views.step_detail(session, run, "a", None, now=NOW)
        events = await run_views.event_views(session, run)
    assert shown is not None and secret not in shown.model_dump_json()
    assert secret not in str(events)
    written = capsys.readouterr()
    assert secret not in caplog.text + written.out + written.err
