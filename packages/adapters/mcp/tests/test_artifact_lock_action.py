"""A locked page's writer: an Action step's own `artifact_db_write`, signed for its run."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from cryptography.fernet import Fernet
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware import capability_gate
from daimon.adapters.mcp.tools import artifacts as artifact_tools
from daimon.adapters.mcp.tools.artifacts import write_impl
from daimon.core.artifact_pages.access import PageChange
from daimon.core.artifact_pages.documents import BatchWrite
from daimon.core.config import ArtifactPagesSettings, Settings
from daimon.core.membership import Membership
from daimon.core.stores import artifact_pages as store
from daimon.core.stores import workflows
from daimon.core.stores.domain import LockReader, LockWriter, PageLock, Role
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_account
from daimon.testing.workflows import World, make_world
from fastmcp.exceptions import ToolError
from sqlalchemy.ext.asyncio import AsyncSession

SEALED = {"sealed": True, "visibility": "private"}
WRITE = {"kind": "action", "tool": "daimon-mcp/artifact_db_write", "args": {"slug": "feed"}}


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


async def _step_auth(world: World, account: uuid.UUID) -> AuthIdentity:
    """The one-call credential `McpToolClient._own_token` signs: the run-as person, the run
    and its running Action step."""
    await world.grant_all()
    run = await world.run(run_as_account_id=account)
    claimed = await world.claim(run.id, "a")
    return AuthIdentity(
        account_id=account, tenant_id=world.tenant_id, role=Role.USER,
        workflow_run_id=run.id, execution_id=claimed.step.id, action_step=True,
    )  # fmt: skip


async def test_a_live_run_of_the_pinned_sealed_version_writes_its_locked_page(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The run of the version the lock pins, run as a reader who manages the page, writes
    a fenced batch drawn from a channel everyone can read; an unpinned workflow's run, or
    a run as someone else, is refused as if the page did not exist."""
    world = await make_world(db_session, {"a": WRITE}, "a", spec_fields=SEALED)
    async with world.sm.begin() as db:
        tenant = await get_tenant(db, world.tenant_id)
        assert tenant is not None
        other = (await make_account(db, tenant=tenant)).id
        page = await store.publish(
            db, tenant_id=world.tenant_id, agent_id="ag_1", account_id=world.owner,
            is_admin=False, slug="feed", title="Feed", html="<p>feed</p>",
            change=PageChange(access="people", people=(other,)), origin=None, new_link=False,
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
        await store.set_lock(
            db, page,
            PageLock(
                readers=(reader, guest), until=datetime.now(UTC) + timedelta(days=1), version=1,
                writer=LockWriter(workflow_id=world.workflow_id, version=1),
            ),
            now=datetime.now(UTC),
        )  # fmt: skip
    readable = {"4241"}

    def member_reads(*_: object) -> object:
        async def may_read(_account: uuid.UUID, channel: str) -> bool:
            return channel in readable

        return may_read

    monkeypatch.setattr(artifact_tools, "member_reads", member_reads)
    runtime = _runtime(world)

    async def write(auth: AuthIdentity) -> int:
        assert await capability_gate.step_refusal(runtime, auth, "artifact_db_write", {}) is None  # type: ignore[arg-type]
        rows = [BatchWrite(collection="_feed", doc_id=n, data={"n": n}) for n in "ab"]
        written = await write_impl(
            runtime,  # type: ignore[arg-type]
            auth,
            slug="feed",
            writes=rows,
            if_revision=0,
            sources=["4241"],  # type: ignore[arg-type]
        )
        return written.revision

    assert await write(await _step_auth(world, world.owner)) == 1, "the pinned writer"
    unpinned = replace(world, workflow_id=flow.id)
    for auth in (await _step_auth(unpinned, world.owner), await _step_auth(world, other)):
        with pytest.raises(ToolError, match="No page named"):
            await write(auth)
