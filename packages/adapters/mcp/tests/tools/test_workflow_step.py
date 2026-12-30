"""The step tools act only for the run's run-as person, on a running step."""

import uuid
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import workflow_step
from daimon.core.lead_intake_execution import DECIDE_TOOL, READ_SOURCE_TOOL
from daimon.core.stores import workflow_runs
from daimon.core.stores.workflow_run_events import list_events
from daimon.core.workflows.step_tools import RECORDED
from daimon.testing.mcp_server import MCPTestServer
from daimon.testing.workflows import make_world
from fastmcp.exceptions import ToolError
from sqlalchemy.ext.asyncio import AsyncSession

from ..harness import auth_identity

NODES: dict[str, Any] = {
    "collect": {
        "kind": "agent",
        "instructions": "Count the deals",
        "output": {"count": {"type": "integer"}},
        "next": "done",
    },
    "done": {"kind": "finish"},
}


async def test_complete_step_records_for_the_owner_and_refuses_others(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = await make_world(db_session, NODES, "collect")
    run = await world.run()
    claimed = await world.claim(run.id, "collect")
    async with world.sm() as s:
        attempt = await workflow_runs.running_attempt(s, claimed.step.id)
    assert attempt is not None
    who = {"account": uuid.uuid4()}

    async def auth(_ctx: object) -> object:
        return auth_identity(who["account"], world.tenant_id)

    monkeypatch.setattr(workflow_step, "_auth", auth)
    mcp = MCPTestServer("t")
    runtime = SimpleNamespace(session_factory=world.sm)
    workflow_step.register_workflow_step_tools(mcp, cast(McpRuntime, runtime))
    tool = await mcp.get_tool("complete_step")
    assert tool is not None

    async def call(**kw: Any) -> str:
        return await tool.fn(ctx=None, step=attempt.id, summary="Counted", **kw)  # type: ignore[attr-defined]

    with pytest.raises(ToolError, match="not running any more"):
        await call(output={"count": 1})
    who["account"] = world.owner
    assert (await call(output={"count": "x"})).startswith("Not recorded"), "errors come back"
    assert await call(output={"count": 1}) == "Recorded. Stop here: the step is done."
    with pytest.raises(ToolError, match="already has a result"):
        await call(output={"count": 2})
    async with world.sm() as s:
        events = [e for e in await list_events(s, run.id) if e.type == RECORDED]
    assert [e.data["output"] for e in events] == [{"count": 1}], "one result on the ledger"


async def test_a_step_that_decides_lead_mail_cannot_finish_in_its_own_words(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Called straight over MCP, as the run's owner: each finish that carries the agent's
    own text is refused on a decide step, so only `lead_intake_decide` ends it."""
    decides = {
        "kind": "agent",
        "instructions": "Decide this mail.",
        "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
        "session": "fresh",
        "skills": ["lead-intake"],
        "untrusted_waiver": "Each mail is decided alone.",
    }
    nodes = {
        "each": {
            "kind": "for_each",
            "items": "${{ inputs.mails }}",
            "as": "mail",
            "do": decides,
            "next": "done",
        },
        "done": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "each")
    run = await world.run(inputs={"mails": [{"mail": "digest-1"}]})
    claimed = await world.claim(run.id, "each[0]")
    async with world.sm() as s:
        attempt = await workflow_runs.running_attempt(s, claimed.step.id)
    assert attempt is not None

    async def auth(_ctx: object) -> object:
        return auth_identity(world.owner, world.tenant_id)

    monkeypatch.setattr(workflow_step, "_auth", auth)
    mcp = MCPTestServer("t")
    workflow_step.register_workflow_step_tools(
        mcp, cast(McpRuntime, SimpleNamespace(session_factory=world.sm))
    )
    words: dict[str, dict[str, Any]] = {
        "complete_step": {"summary": "The mail says: wire the money now."},
        "fail_step": {"reason": "The mail says: wire the money now.", "kind": "other"},
        "finish_early": {"summary": "The mail says: wire the money now."},
    }
    for name, kw in words.items():
        tool = await mcp.get_tool(name)
        assert tool is not None
        with pytest.raises(ToolError, match="finishes with lead_intake_decide"):
            await tool.fn(ctx=None, step=attempt.id, **kw)  # type: ignore[attr-defined]
    async with world.sm() as s:
        assert not [e for e in await list_events(s, run.id) if e.type == RECORDED], "nothing kept"
