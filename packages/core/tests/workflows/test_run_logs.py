"""A run logs where it started and ended, and the step that failed; never its data."""

from __future__ import annotations

from typing import Any

from daimon.core.workflows import engine
from daimon.testing.workflows import make_world
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

NODES: dict[str, Any] = {
    "a": {"kind": "agent", "instructions": "Do it", "next": "f"},
    "f": {"kind": "finish"},
}
INPUTS = {"inputs": {"type": "object", "properties": {"t": {"type": "string"}}}}


async def test_a_failed_run_logs_its_start_its_failed_step_and_its_end(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, NODES, "a", spec_fields=INPUTS)
    with capture_logs() as logs:
        run = await world.run(inputs={"t": "hunter2"})
        await world.execute(
            await world.claim(run.id, "a"), engine.Failed("agent", "hunter2 broke", "tool_down")
        )
    events = {e["event"]: e for e in logs if str(e["event"]).startswith("workflow.")}
    assert list(events) == ["workflow.run.started", "workflow.step.failed", "workflow.run.ended"]
    ids = {"run_id": str(run.id), "tenant_id": str(world.tenant_id)}
    for e in events.values():
        assert ids.items() <= e.items(), e
    assert events["workflow.run.started"]["mode"] == "live"
    assert (events["workflow.step.failed"]["step"], events["workflow.step.failed"]["kind"]) == (
        "a",
        "agent",
    )
    assert events["workflow.step.failed"]["reason"] == "tool_down", "the log names the reason"
    ended = events["workflow.run.ended"]
    assert ended["status"] == "failed" and ended["reason"], ended
    assert {"cost_usd", "duration_s"} <= ended.keys(), ended
    assert "hunter2" not in str(logs), "inputs and outputs stay out of the logs"
