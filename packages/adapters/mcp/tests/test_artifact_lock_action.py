"""A locked page's writer: an Action step's own `artifact_db_write`, signed for its run, gets
data back, as the engine sees it."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from cryptography.fernet import Fernet
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware import capability_gate
from daimon.adapters.mcp.tools import artifacts as artifact_tools
from daimon.adapters.mcp.tools.artifacts import register_artifact_tools
from daimon.core.artifact_pages.access import PageChange
from daimon.core.config import ArtifactPagesSettings, Settings
from daimon.core.mcp_tool_call import McpToolSession
from daimon.core.membership import Membership
from daimon.core.stores import artifact_pages as store
from daimon.core.stores import workflow_runs, workflows
from daimon.core.stores.domain import LockReader, LockWriter, PageLock, Role
from daimon.core.stores.tenants import get_tenant
from daimon.core.workflows import engine
from daimon.core.workflows.spec import ActionNode
from daimon.core.workflows.taint import untrusted_output
from daimon.testing.factories import make_account
from daimon.testing.workflows import World, make_world
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from sqlalchemy.ext.asyncio import AsyncSession

SEALED = {"sealed": True, "visibility": "private"}
WRITE = {
    "kind": "action", "tool": "daimon-mcp/artifact_db_write", "args": {"slug": "feed"}, "next": "q"
}  # fmt: skip
QUERY = {"kind": "action", "tool": "daimon-mcp/artifact_db_query", "args": {"slug": "feed"}}


class _Seat(Middleware):
    """Seats the step's credential, as the identity middleware does for its token."""

    def __init__(self, auth: AuthIdentity) -> None:
        self._auth = auth

    async def on_call_tool(self, context: MiddlewareContext[Any], call_next: CallNext) -> Any:
        assert context.fastmcp_context is not None
        await context.fastmcp_context.set_state("auth", self._auth, serializable=False)
        return await call_next(context)


def _runtime(world: World) -> SimpleNamespace:
    resolver = SimpleNamespace(resolve=lambda *_a, **_k: Membership(is_member=True))  # pyright: ignore[reportUnknownLambdaType]
    settings = Settings(
        _env_file=None,  # pyright: ignore[reportCallIssue]
        database={"url": "postgresql+asyncpg://u:p@h/db"},  # pyright: ignore[reportArgumentType]
        web={"public_url": "https://daimon.example.com"},  # pyright: ignore[reportArgumentType]
        crypto={"keys": [Fernet.generate_key().decode()]},  # pyright: ignore[reportArgumentType]
        artifact_pages=ArtifactPagesSettings(workspaces="*"),
        features={"artifacts": "on"},
    )
    return SimpleNamespace(
        session_factory=world.sm, settings=settings, membership_resolver=resolver
    )


def _step(world: World, account: uuid.UUID, claimed: Any) -> AuthIdentity:
    """The one-call credential `McpToolClient._own_token` signs: the run-as person, the run
    and its running Action step."""
    return AuthIdentity(
        account_id=account, tenant_id=world.tenant_id, role=Role.USER,
        workflow_run_id=claimed.step.run_id, execution_id=claimed.step.id, action_step=True,
    )  # fmt: skip


async def _step_auth(world: World, account: uuid.UUID) -> AuthIdentity:
    await world.grant_all()
    run = await world.run(run_as_account_id=account)
    return _step(world, account, await world.claim(run.id, "a"))


async def _action(
    runtime: Any, auth: AuthIdentity, tool: str, args: dict[str, Any]
) -> dict[str, Any]:
    """The step's output: the real tool behind the step's gate, read as the engine reads it."""
    assert await capability_gate.step_refusal(runtime, auth, tool, args) is None
    mcp = FastMCP("t")
    mcp.add_middleware(_Seat(auth))
    register_artifact_tools(mcp, runtime)
    async with Client(mcp) as client:
        raw = await client.call_tool_mcp(tool, args)
    if raw.is_error:
        raise ToolError(str(raw.content))
    sent = raw.model_dump(mode="json", by_alias=True, exclude_none=True)
    session = SimpleNamespace(call_tool_result=AsyncMock(return_value=sent))
    result = await McpToolSession.call_tool(session, tool, args)  # type: ignore[arg-type]
    return {"sent": True, "result": result}


async def _locked_feed(
    world: World, *, until: timedelta = timedelta(days=1)
) -> tuple[uuid.UUID, workflows.WorkflowRow]:
    """The page `feed`, locked for its owner and `other`, an editor who is also a reader, to
    the pinned version of the world's workflow; returns `other` and an unpinned workflow."""
    async with world.sm.begin() as db:
        tenant = await get_tenant(db, world.tenant_id)
        assert tenant is not None
        other = (await make_account(db, tenant=tenant)).id
        page = await store.publish(
            db, tenant_id=world.tenant_id, agent_id="ag_1", account_id=world.owner,
            is_admin=False, slug="feed", title="Feed", html="<p>feed</p>",
            change=PageChange(access="people", editors=(other,)), origin=None, new_link=False,
            now=datetime.now(UTC), limits=ArtifactPagesSettings(),
        )  # fmt: skip
        flow = await workflows.create_workflow(
            db, tenant_id=world.tenant_id, owner_account_id=world.owner, name="T", spec={}
        )
        pinned = await workflows.get_version(
            db, tenant_id=world.tenant_id, workflow_id=world.workflow_id, number=1
        )
        assert pinned is not None
        await workflows.publish_version(
            db, tenant_id=world.tenant_id, workflow_id=flow.id, spec=pinned.spec, spec_hash="h",
            source="web", published_by=world.owner,
        )  # fmt: skip
        reader = LockReader(
            email="ada@example.com", google_sub="ada", discord_id="1", account_id=world.owner
        )
        guest = LockReader(
            email="bo@example.com", google_sub="bo", discord_id="2", account_id=other
        )
        now = datetime.now(UTC)
        await store.set_lock(
            db, page,
            PageLock(
                readers=(reader, guest), until=now + until, version=1,
                writer=LockWriter(workflow_id=world.workflow_id, version=1),
            ),
            now=now - timedelta(days=2),
        )  # fmt: skip
    return other, flow


def _batch(n: str = "ab") -> dict[str, Any]:
    rows = [{"collection": "_feed", "doc_id": c, "data": {"n": c}} for c in n]
    return {"slug": "feed", "writes": rows, "if_revision": 0, "sources": ["4241"]}


def _readable(monkeypatch: pytest.MonkeyPatch) -> None:
    def member_reads(*_: object) -> object:
        async def may_read(_account: uuid.UUID, channel: str) -> bool:
            return channel == "4241"

        return may_read

    monkeypatch.setattr(artifact_tools, "member_reads", member_reads)


async def test_a_live_run_of_the_pinned_sealed_version_writes_its_locked_page(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The run of the version the lock pins, run as a reader who manages the page, writes
    a fenced batch drawn from a channel everyone can read; an unpinned workflow's run, or
    a step credential for another reader who manages the page, is refused as if the page
    did not exist."""
    world = await make_world(db_session, {"a": WRITE, "q": QUERY}, "a", spec_fields=SEALED)
    other, flow = await _locked_feed(world)
    _readable(monkeypatch)
    runtime = _runtime(world)
    batch = _batch()

    await world.grant_all()
    run = await world.run(run_as_account_id=world.owner)
    wrote = await world.claim(run.id, "a")
    written = await _action(runtime, _step(world, world.owner, wrote), "artifact_db_write", batch)
    assert written == {"sent": True, "result": {"revision": 1, "deleted": False}}, (
        "the pinned writer"
    )
    await world.execute(wrote, engine.Succeeded(written))
    asked = await world.claim(run.id, "q")
    query = {"slug": "feed", "collection": "_feed"}
    read = await _action(runtime, _step(world, world.owner, asked), "artifact_db_query", query)
    docs = read["result"]["documents"]
    assert read == {"sent": True, "result": {"revision": 1, "documents": docs}}, "data, not text"
    assert [(d["id"], d["data"], d["revision"]) for d in docs] == [
        ("a", {"n": "a"}, 1), ("b", {"n": "b"}, 1)
    ]  # fmt: skip
    for node in (WRITE, QUERY):
        assert untrusted_output(ActionNode.model_validate(node)), "outside input, as read_window"
    unpinned = replace(world, workflow_id=flow.id)
    again = await world.run(run_as_account_id=world.owner)
    as_other = _step(world, other, await world.claim(again.id, "a"))
    for auth in (await _step_auth(unpinned, world.owner), as_other):
        with pytest.raises(ToolError, match="No page named"):
            await _action(runtime, auth, "artifact_db_write", batch)


async def test_a_run_writes_only_while_it_runs_live_and_the_lock_has_not_ended(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pinned workflow's run is refused once its lock's `until` has passed, once it is
    no longer running, and when it is a test run."""
    world = await make_world(db_session, {"a": WRITE, "q": QUERY}, "a", spec_fields=SEALED)
    await _locked_feed(world)
    _readable(monkeypatch)
    runtime = _runtime(world)
    await world.grant_all()

    async def attempt(**kw: Any) -> dict[str, Any]:
        run = await world.run(run_as_account_id=world.owner, **kw)
        return await _action(
            runtime, _step(world, world.owner, await world.claim(run.id, "a")),
            "artifact_db_write", _batch(),
        )  # fmt: skip

    assert (await attempt())["result"]["revision"] == 1, "a live, running run writes"
    with pytest.raises(ToolError, match="No page named"):
        await attempt(mode="test")
    run = await world.run(run_as_account_id=world.owner)
    claimed = await world.claim(run.id, "a")
    async with world.sm.begin() as db:
        await workflow_runs.update_run(db, run.id, status="cancelled")
    with pytest.raises(ToolError, match="No page named"):
        # The step's own gate refuses a run that is no longer running first; the page's
        # lock must refuse it on its own.
        await artifact_tools.write_impl(
            runtime, _step(world, world.owner, claimed), slug="feed",
            collection="_feed", doc_id="c", data={},
        )  # fmt: skip


async def test_a_run_is_refused_once_its_locks_until_has_passed(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = await make_world(db_session, {"a": WRITE, "q": QUERY}, "a", spec_fields=SEALED)
    await _locked_feed(world, until=timedelta(seconds=-1))
    _readable(monkeypatch)
    runtime = _runtime(world)
    with pytest.raises(ToolError, match="No page named"):
        await _action(runtime, await _step_auth(world, world.owner), "artifact_db_write", _batch())
