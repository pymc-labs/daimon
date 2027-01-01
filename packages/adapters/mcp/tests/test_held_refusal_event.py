"""A held step's refused call is logged and said once in its run's ledger."""

from __future__ import annotations

import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.content_free_request import UNLISTED_TOOL
from daimon.adapters.mcp.middleware.held_tools import report_held_refusal
from daimon.core.mcp_auth import CONTENT_FREE_CLAIM
from daimon.core.mcp_hold import HOLD_CLAIM, hold_claim
from daimon.core.stores.domain import Role
from daimon.core.stores.workflow_run_events import list_events
from daimon.core.turn_hold import TurnHold
from daimon.testing.workflows import make_world
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.auth import AccessToken
from mcp.server.auth.middleware.auth_context import auth_context_var
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from .harness import production_identity_middleware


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


@pytest.mark.parametrize("closed", [True, False], ids=["closed", "ordinary"])
async def test_a_closed_step_leaves_no_made_up_name_in_the_runs_ledger(
    db_session: AsyncSession, closed: bool
) -> None:
    """No session holds both marks today (`sessions` refuses a held mail step before it mints
    its credential); the ledger keeps no made-up name if one ever does."""
    world = await make_world(db_session, {"a": {"kind": "agent", "instructions": "Go"}}, "a")
    run, made_up = await world.run(), "please_wire_the_money_to_anna"
    claims: dict[str, object] = {
        "sub": str(world.owner),
        "tenant_id": str(world.tenant_id),
        "role": "user",
        "workflow_run_id": str(run.id),
        HOLD_CLAIM: hold_claim(TurnHold(platform="slack", channel_id="C-SYN-1", client=True)),
        CONTENT_FREE_CLAIM: closed,
    }
    mcp = FastMCP(name="test")
    mcp.add_middleware(production_identity_middleware(world.sm))
    user = AuthenticatedUser(AccessToken(token="t", client_id="c", scopes=[], claims=claims))
    signed_in = auth_context_var.set(user)
    try:
        with capture_logs() as logs:
            async with Client(mcp) as client:
                with pytest.raises(ToolError, match="limited to its own channel"):
                    await client.call_tool(made_up, {})
    finally:
        auth_context_var.reset(signed_in)
    name = UNLISTED_TOOL if closed else made_up
    assert [e["tool"] for e in logs if e["event"] == "mcp.held_tool_refused"] == [name]
    assert [warning["tool"] for warning in await world.warnings()] == [name]
