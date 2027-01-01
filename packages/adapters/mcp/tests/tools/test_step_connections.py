"""A workflow step's tool list holds what `use_tool` and its siblings reach, not their names."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.core.connections import chat_cards
from daimon.core.lead_intake_execution import lane_grant
from daimon.core.posted_controls import PostedCard
from daimon.core.purge import purge_account
from daimon.core.stores import connection_approvals
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import get_account, set_role
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Role
from daimon.core.workflows.agent_step import LISTED_ONLY
from daimon.testing.connection_server import run_asks
from daimon.testing.factories import make_platform_principal
from daimon.testing.shared_connections import FakeServer, SharedConnection, share_connection, tool
from daimon.testing.workflows import make_world
from fastmcp.exceptions import ToolError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..hub.test_connections import Server
from .agent_turns import agent_turns
from .test_connection_use import Scene

TOOLS = [tool("search", reads=True, q="string"), tool("post", reads=False, text="string")]
SEARCH = {"connection": "Docs", "tool": "search", "arguments": {"q": "x"}}


async def _step(
    db_session: AsyncSession, listed: list[str] | None
) -> tuple[Scene, SharedConnection, AuthIdentity]:
    """A running agent step with `listed` as its tool list, and its session's credential."""
    turns = await agent_turns(async_sessionmaker(db_session.bind, expire_on_commit=False))
    node: dict[str, Any] = {"kind": "agent", "agent": "Analyst", "instructions": "Go"}
    if listed is not None:
        node["tools"] = listed
    world = await make_world(db_session, {"a": node}, "a", tenant=turns.tenant)
    await world.grant_all()
    held = await share_connection(
        world.sm, world.settings, tenant_id=world.tenant_id,
        server=FakeServer(TOOLS),
    )  # fmt: skip
    turns.runtime = replace(turns.runtime, settings=world.settings, connections=held.deps)
    await make_platform_principal(
        db_session, platform="discord", external_id="owner", tenant=turns.tenant,
        account=await get_account(db_session, world.owner),
    )  # fmt: skip
    await db_session.commit()
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    assert claimed.step.lane is not None, "a running step has a lane"
    step = turns.auth(
        world.owner, platform=None, platform_user_id=None, chat_session_id=None,
        workflow_run_id=run.id, execution_id=lane_grant(run.id, claimed.step.lane),
    )  # fmt: skip
    return Scene(turns, Server([])), held, step


async def test_a_listed_step_is_shown_and_runs_only_its_tools(db_session: AsyncSession) -> None:
    scene, held, step = await _step(db_session, ["docs/search"])

    shown = await scene.call("what_can_i_use", identity=step)
    found = await scene.call("find_tools", {"query": "search post"}, identity=step)

    assert shown == (
        "- Docs (docs)\n  Tools: search (reads)\n\n"
        "Run a tool with use_tool, and one that says ask first with make_change. "
        "find_tools searches them by what they do."
    )
    assert "search on Docs" in found and "post on" not in found, found
    for name, sent in {
        "make_change": SEARCH | {"tool": "post"},
        "read_skill": {"connection": "Docs", "skill": "notes"},
        "read_knowledge": {"connection": "Docs", "uri": "docs://notes"},
    }.items():
        with pytest.raises(ToolError, match=LISTED_ONLY):
            await scene.call(name, sent, identity=step)
    await scene.call("use_tool", SEARCH, identity=step)
    assert held.server.calls == [("search", {"q": "x"})], "only the listed tool was reached"


async def test_a_step_that_lists_another_server_is_shown_no_connection(
    db_session: AsyncSession,
) -> None:
    scene, held, step = await _step(db_session, ["other/search"])

    assert "Docs" not in await scene.call("what_can_i_use", identity=step)
    with pytest.raises(ToolError):
        await scene.call("use_tool", SEARCH, identity=step)
    assert held.server.calls == [], "nothing was reached"


async def test_a_steps_tool_is_refused_while_the_connection_refuses_it(
    db_session: AsyncSession,
) -> None:
    scene, held, step = await _step(db_session, ["docs/search"])
    await held.pause()

    with pytest.raises(ToolError, match="is paused"):
        await scene.call("use_tool", SEARCH, identity=step)
    assert held.server.calls == [], "nothing was reached"


async def _run_of(session: AsyncSession) -> tuple[uuid.UUID, uuid.UUID]:
    """The workflow of the one run there is, and the person it runs for."""
    row = (
        await session.execute(text("SELECT workflow_id, run_as_account_id FROM workflow_runs"))
    ).one()
    return row.workflow_id, row.run_as_account_id


async def test_a_step_whose_owner_was_erased_messages_nobody(
    db_session: AsyncSession,
) -> None:
    """A run already under way outlives the erasure of the person it runs for: its next call
    is refused, and no admin is messaged: the workflow's page shows what it lost."""
    scene, held, step = await _step(db_session, None)
    turns, sm = scene.turns, scene.sessions
    async with sm.begin() as session:
        await set_role(session, turns.ana.id, Role.ADMIN)
        await set_dm_enabled(session, tenant_id=turns.tenant.id, enabled=True)
        workflow, owner = await _run_of(session)
        await session.execute(  # shared, it outlives its owner
            text("UPDATE workflows SET visibility = 'shared' WHERE id = :id"), {"id": workflow}
        )
        await connection_approvals.approve(
            session, tenant_id=turns.tenant.id, account_id=owner, connection_id=held.conn.id
        )
    await purge_account(sm=sm, account_id=owner, doors=(), confirmation=None)

    with pytest.raises(ToolError):
        await scene.call("use_tool", SEARCH, identity=step)

    sent: list[tuple[str, str]] = []

    async def send(_: object, user: str, card: PostedCard) -> object:
        sent.append((user, card.headline))
        return object()

    for _ in range(2):
        await chat_cards.follow(
            held.deps.changes, turns.runtime.settings, platform="discord", send=send,
            now=datetime.now(UTC),
        )  # fmt: skip
    assert sent == []
    async with sm() as session:
        asks = await run_asks(session, kind="workflow", place_id=str(workflow))
    assert [ask.state for ask in asks] == ["failed"], "the page still shows it"


async def test_a_step_reaches_a_connection_only_with_its_owner_s_one_yes(
    db_session: AsyncSession,
) -> None:
    scene, held, step = await _step(db_session, None)
    async with scene.sessions.begin() as session:
        workflow, owner = await _run_of(session)
        ids = {"tenant_id": held.conn.tenant_id, "connection_id": held.conn.id}
        await store.set_preapproved(session, **ids, preapproved=False)

    with pytest.raises(ToolError):
        await scene.call("use_tool", SEARCH, identity=step)
    assert held.server.calls == [], "without the yes nothing was reached"

    async with scene.sessions.begin() as session:
        (ask,) = await run_asks(session, kind="workflow", place_id=str(workflow))
        assert (ask.state, ask.account_id) == ("pending", owner), "its owner is asked"
        await connection_approvals.approve(session, **ids, account_id=owner)
    await scene.call("use_tool", SEARCH, identity=step)
    assert held.server.calls == [("search", {"q": "x"})], "with it the step reads"
