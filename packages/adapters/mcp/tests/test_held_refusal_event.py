"""A held step's refused call is logged and said once in its run's ledger."""

from __future__ import annotations

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.held_tools import report_held_refusal
from daimon.core.stores.domain import Role
from daimon.core.stores.workflow_run_events import list_events
from daimon.testing.workflows import make_world
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs


async def test_a_refused_held_call_is_logged_and_said_once_in_the_runs_ledger(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"a": {"kind": "agent", "instructions": "Go"}}, "a")
    run = await world.run()
    held = AuthIdentity(
        account_id=world.owner, tenant_id=world.tenant_id, role=Role.USER, workflow_run_id=run.id
    )
    with capture_logs() as logs:
        await report_held_refusal(world.sm, held, "list_agents")
        await report_held_refusal(world.sm, held, "archive_agent")
    assert [e["event"] for e in logs] == ["mcp.held_tool_refused"] * 2, logs
    async with world.sm() as s:
        events = await list_events(s, run.id, types=["step.warning"])
    assert [e.data["tool"] for e in events] == ["list_agents"], "once per run, as a warning"
    assert "list_agents" not in str(events[0].data["message"]), "the words name no tool"
