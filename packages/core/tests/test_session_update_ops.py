"""What each in-place op actually sends to a live MA session.

Driven through the stateful sessions fake at the transport level, so every
request goes through the real SDK's parameter validation and response parsing
— a method-level mock would accept a `sessions.update` body that MA rejects.
"""

from __future__ import annotations

import io
import json
import re
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from anthropic.types.beta.beta_managed_agents_custom_tool import BetaManagedAgentsCustomTool
from anthropic.types.beta.beta_managed_agents_custom_tool_input_schema import (
    BetaManagedAgentsCustomToolInputSchema,
)
from anthropic.types.beta.beta_managed_agents_mcp_server_url_definition import (
    BetaManagedAgentsMCPServerURLDefinition,
)
from anthropic.types.beta.sessions.beta_managed_agents_file_resource import (
    BetaManagedAgentsFileResource,
)
from daimon.core.config import McpSettings
from daimon.core.credential_env import assemble_env_bytes
from daimon.core.credential_requests import mint_request_token
from daimon.core.features.model_input import SessionToolset, builtin_enabled
from daimon.core.session_compat import (
    DEFAULT_MA_CAPABILITIES,
    RemirrorVaultCredentials,
    ReplaceEnvFile,
    ReplaceToolsAndMcpServers,
    ReuseAsIs,
    UpdateInPlace,
    decide_session_compatibility,
)
from daimon.core.session_snapshot import (
    DeclaredReceiver,
    SessionSnapshot,
    hash_env_bytes,
    hash_mcp_servers,
    hash_tools,
    snapshot_from_created_session,
)
from daimon.core.session_update_ops import (
    AppliedOps,
    EnvMountLost,
    SessionBusy,
    apply_update_ops,
)
from daimon.core.stores import credential_requests as requests_store
from daimon.core.stores import mcp_oauth_flows as flows_store
from daimon.core.stores.agent_files import list_agent_files
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.mcp_tokens import list_mcp_tokens
from daimon.core.stores.pending_file_deletes import list_due_pending_file_deletes
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.testing.builders import new_agent_file
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.stored_rows import mark_flow_completed
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    NotHandled,
    build_fake_anthropic,
    combine_handlers,
    make_fake_ma_handler,
)
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import SecretStr
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

_NOW = datetime(2026, 9, 13, 12, 0, tzinfo=UTC)
_AGENT_ID = "ag_update_ops"
_ENV_ID = "env_update_ops"


def _agent(
    *,
    tools: list[BetaManagedAgentsCustomTool] | None = None,
    mcp_servers: list[BetaManagedAgentsMCPServerURLDefinition] | None = None,
) -> BetaManagedAgentsAgent:
    return ma_agent(
        id=_AGENT_ID,
        name="daimon",
        tools=tools or [],
        mcp_servers=mcp_servers or [],
        version=2,
        created_at=_NOW,
    )


def _register_agent(ma_state: FakeMAState) -> None:
    ma_state.agents[_AGENT_ID] = {
        "id": _AGENT_ID,
        "type": "agent",
        "name": "daimon",
        "version": 1,
        "model": {"id": "claude-sonnet-4-6"},
        "system": None,
        "description": None,
        "metadata": {},
        "mcp_servers": [],
        "tools": [],
        "skills": [],
        "created_at": _NOW.isoformat(),
        "updated_at": _NOW.isoformat(),
    }


def _build_client(state: FakeSessionsState, *, before: list[Any] | None = None) -> AsyncAnthropic:
    handlers = list(before or [])
    handlers.extend([make_fake_sessions_handler(state), make_fake_ma_handler(state.ma)])
    return build_fake_anthropic(combine_handlers(*handlers))


async def _session_with_env(
    client: AsyncAnthropic, *, content: bytes
) -> tuple[str, SessionSnapshot]:
    """A live session with one mounted `.env`, plus the snapshot recording it."""
    uploaded = await client.beta.files.upload(file=(".env", io.BytesIO(content), "text/plain"))
    created = await client.beta.sessions.create(
        agent=_AGENT_ID,
        environment_id=_ENV_ID,
        resources=[{"type": "file", "file_id": uploaded.id, "mount_path": ".env"}],
    )
    snapshot = snapshot_from_created_session(
        created,
        env_sha256=hash_env_bytes(content),
        env_file_id=None,
        repo_token_issued_at=None,
        vault_id=None,
        sent_skills=created.agent.skills,
    )
    return created.id, snapshot


async def _apply(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    ops: tuple[Any, ...],
    session_id: str,
    recorded: SessionSnapshot,
    tenant_id: uuid.UUID,
    agent_uuid: uuid.UUID,
    agent: BetaManagedAgentsAgent | None = None,
    account_id: uuid.UUID | None = None,
) -> AppliedOps | SessionBusy:
    return await apply_update_ops(
        client,
        sessionmaker,
        ops=ops,
        session_id=session_id,
        recorded=recorded,
        agent=agent if agent is not None else _agent(),
        tenant_id=tenant_id,
        agent_uuid=agent_uuid,
        account_id=account_id if account_id is not None else uuid.uuid4(),
        mcp=McpSettings(),
        tool_safety=OPEN_TOOL_SAFETY,
        fernet=None,
        github_fallback_pat="ghp_fallback",
        github_app_id=None,
        github_app_private_key=None,
        now=_NOW,
    )


async def test_tools_update_sends_both_full_arrays_and_never_vault_ids(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    state = FakeSessionsState(ma=FakeMAState())
    _register_agent(state.ma)
    bodies: list[dict[str, Any]] = []

    def _capture(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.count("/") == 3:
            import json

            bodies.append(json.loads(request.content))
        raise NotHandled

    client = _build_client(state, before=[_capture])
    session_id, recorded = await _session_with_env(client, content=b"A=1\n")

    tool = BetaManagedAgentsCustomTool(
        description="search the corpus",
        input_schema=BetaManagedAgentsCustomToolInputSchema(type="object"),
        name="search",
        type="custom",
    )
    server = BetaManagedAgentsMCPServerURLDefinition(
        name="linear", type="url", url="https://mcp.example/linear"
    )
    agent = _agent(tools=[tool], mcp_servers=[server])

    result = await _apply(
        client,
        db_session_factory,
        ops=(ReplaceToolsAndMcpServers(),),
        session_id=session_id,
        recorded=recorded,
        tenant_id=tenant.id,
        agent_uuid=uuid.uuid4(),
        agent=agent,
    )

    assert isinstance(result, AppliedOps), "an idle session accepts the agent update"
    update_bodies = [b for b in bodies if "agent" in b]
    assert len(update_bodies) == 1, "the op must send exactly one sessions.update"
    sent = update_bodies[0]["agent"]
    assert [t["name"] for t in sent["tools"]] == ["search"], (
        "the update must carry the agent's whole tool array, not a patch"
    )
    assert [s["name"] for s in sent["mcp_servers"]] == ["linear"], (
        "the update must carry the whole mcp_servers array alongside tools"
    )
    assert "vault_ids" not in update_bodies[0], "MA rejects vault_ids on update; never send it"
    assert result.snapshot.tools_sha256 == hash_tools([tool]), (
        "the returned snapshot must hash the tools the session now runs"
    )
    assert result.snapshot.mcp_servers_sha256 == hash_mcp_servers([server]), (
        "the returned snapshot must hash the mcp_servers the session now runs"
    )
    assert result.applied == ("tools", "mcp_servers"), "the op reports both axes it replaced"


async def test_env_replacement_deletes_the_old_resource_before_adding_the_new_one(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    agent_uuid = uuid.uuid4()
    await new_agent_file(db_session, tenant, agent_id=agent_uuid, key="TOGGL_TOKEN", content="tok")
    await db_session.commit()

    state = FakeSessionsState(ma=FakeMAState())
    _register_agent(state.ma)
    calls: list[tuple[str, str]] = []

    def _record(request: httpx.Request) -> httpx.Response:
        assert not ("/files/" in request.url.path and request.method == "GET"), (
            "mounted files are never downloaded"
        )
        if "/resources" in request.url.path:
            calls.append((request.method, request.url.path))
        raise NotHandled

    client = _build_client(state, before=[_record])
    session_id, recorded = await _session_with_env(client, content=b"OLD=1\n")
    old_resource_id = recorded.env_resource_id
    assert old_resource_id is not None, "the created session must carry a .env resource"

    result = await _apply(
        client,
        db_session_factory,
        ops=(ReplaceEnvFile(old_resource_id=old_resource_id, old_file_id=recorded.env_file_id),),
        session_id=session_id,
        recorded=recorded,
        tenant_id=tenant.id,
        agent_uuid=agent_uuid,
    )

    assert isinstance(result, AppliedOps), "the swap must succeed on an idle session"
    assert [method for method, _ in calls] == ["DELETE", "POST"], (
        "MA rejects a second resource at an occupied mount path: delete, then add"
    )
    assert calls[0][1].endswith(old_resource_id), "the delete must name the recorded resource"

    async with db_session_factory() as session:
        rows = await list_agent_files(session, tenant_id=tenant.id, agent_id=agent_uuid)
    assert result.snapshot.env_sha256 == hash_env_bytes(assemble_env_bytes(rows, github="keep")), (
        "the snapshot must record the hash of the bytes now mounted"
    )
    assert result.snapshot.env_resource_id is not None, (
        "the snapshot must record the new resource so the next swap can delete it"
    )
    assert result.snapshot.env_resource_id != old_resource_id, (
        "the new mount is a different resource"
    )

    mounted = [
        resource
        for resource in state.resources[session_id]
        if isinstance(resource, BetaManagedAgentsFileResource)
    ]
    assert len(mounted) == 1, "the session must end with exactly one .env mounted"
    assert state.sandbox[session_id]["/mnt/session/uploads/.env"] == b"TOGGL_TOKEN=tok\n", (
        "the session must be able to read the new secrets at the same path"
    )
    await new_agent_file(
        db_session, tenant, agent_id=agent_uuid, key="CUSTOM_KEY", content="ghs_" + "a" * 20
    )
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="github_user_access",
        value="on",
        set_by=None,
        surface="cli",
    )
    await db_session.commit()
    personal = await _apply(
        client,
        db_session_factory,
        ops=(
            ReplaceEnvFile(
                old_resource_id=result.snapshot.env_resource_id,
                old_file_id=result.snapshot.env_file_id,
            ),
        ),
        session_id=session_id,
        recorded=result.snapshot,
        tenant_id=tenant.id,
        agent_uuid=agent_uuid,
    )
    assert isinstance(personal, AppliedOps)
    assert state.sandbox[session_id]["/mnt/session/uploads/.env"] == b"TOGGL_TOKEN=tok\n"
    assert personal.snapshot.env_sha256 == hash_env_bytes(b"TOGGL_TOKEN=tok\n")


async def test_env_replacement_enqueues_the_new_file_for_ttl_deletion(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    agent_uuid = uuid.uuid4()
    await new_agent_file(db_session, tenant, agent_id=agent_uuid, key="KEY", content="v")
    await db_session.commit()

    state = FakeSessionsState(ma=FakeMAState())
    _register_agent(state.ma)
    client = _build_client(state)
    session_id, recorded = await _session_with_env(client, content=b"OLD=1\n")

    result = await _apply(
        client,
        db_session_factory,
        ops=(ReplaceEnvFile(old_resource_id=recorded.env_resource_id, old_file_id=None),),
        session_id=session_id,
        recorded=recorded,
        tenant_id=tenant.id,
        agent_uuid=agent_uuid,
    )
    assert isinstance(result, AppliedOps)

    async with db_session_factory() as session:
        due = await list_due_pending_file_deletes(session, now=datetime.now(UTC).replace(year=2030))
    assert [row.file_id for row in due] == [result.snapshot.env_file_id], (
        "the uploaded .env is disposable and must be queued for deletion like every other"
    )


async def test_env_replacement_finds_the_mounted_env_when_no_resource_id_was_recorded(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A backfilled snapshot may not name the resource; the session does."""
    tenant = await make_tenant(db_session)
    agent_uuid = uuid.uuid4()
    await new_agent_file(db_session, tenant, agent_id=agent_uuid, key="KEY", content="v")
    await db_session.commit()

    state = FakeSessionsState(ma=FakeMAState())
    _register_agent(state.ma)
    client = _build_client(state)
    session_id, recorded = await _session_with_env(client, content=b"OLD=1\n")
    old_resource_id = recorded.env_resource_id

    result = await _apply(
        client,
        db_session_factory,
        ops=(ReplaceEnvFile(old_resource_id=None, old_file_id=None),),
        session_id=session_id,
        recorded=recorded.model_copy(update={"env_resource_id": None}),
        tenant_id=tenant.id,
        agent_uuid=agent_uuid,
    )

    assert isinstance(result, AppliedOps)
    remaining = [
        resource.id
        for resource in state.resources[session_id]
        if isinstance(resource, BetaManagedAgentsFileResource)
    ]
    assert old_resource_id not in remaining, "the listed .env mount must have been deleted"
    assert len(remaining) == 1, "and replaced by exactly one new mount"


async def test_env_replacement_that_keeps_nothing_only_removes_the_mount(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """`agent_env_file` Off: the saved keys stay, the session's `.env` goes."""
    tenant = await make_tenant(db_session)
    agent_uuid = uuid.uuid4()
    await new_agent_file(db_session, tenant, agent_id=agent_uuid, key="KEY", content="v")
    await db_session.commit()

    state = FakeSessionsState(ma=FakeMAState())
    _register_agent(state.ma)
    client = _build_client(state)
    session_id, recorded = await _session_with_env(client, content=b"OLD=1\n")

    connection = db_session.bind
    assert isinstance(connection, AsyncConnection)
    statements: list[str] = []

    def observe(_conn, _cursor, statement, _params, _context, _many):
        statements.append(statement)

    event.listen(connection.sync_connection, "before_cursor_execute", observe)
    try:
        result = await _apply(
            client,
            db_session_factory,
            ops=(
                ReplaceEnvFile(
                    old_resource_id=recorded.env_resource_id, old_file_id=None, keep=False
                ),
            ),
            session_id=session_id,
            recorded=recorded,
            tenant_id=tenant.id,
            agent_uuid=agent_uuid,
        )
    finally:
        event.remove(connection.sync_connection, "before_cursor_execute", observe)

    assert isinstance(result, AppliedOps)
    assert not [
        r for r in state.resources[session_id] if isinstance(r, BetaManagedAgentsFileResource)
    ], "no .env is mounted"
    assert result.snapshot.env_sha256 is None
    assert not any("feature_values" in statement for statement in statements)


async def test_env_replacement_clears_the_recorded_env_when_the_add_fails_after_the_delete(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The session now has no `.env`; the snapshot must say so, or the next
    bind would try to delete a resource that is already gone instead of
    mounting the secrets the caller saved."""
    tenant = await make_tenant(db_session)
    agent_uuid = uuid.uuid4()
    await new_agent_file(db_session, tenant, agent_id=agent_uuid, key="KEY", content="v")
    await db_session.commit()

    state = FakeSessionsState(ma=FakeMAState())
    _register_agent(state.ma)

    def _refuse_add(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/resources"):
            return httpx.Response(
                500,
                json={"type": "error", "error": {"type": "api_error", "message": "boom"}},
            )
        raise NotHandled

    client = _build_client(state, before=[_refuse_add])
    session_id, recorded = await _session_with_env(client, content=b"OLD=1\n")

    with pytest.raises(EnvMountLost) as raised:
        await _apply(
            client,
            db_session_factory,
            ops=(ReplaceEnvFile(old_resource_id=recorded.env_resource_id, old_file_id=None),),
            session_id=session_id,
            recorded=recorded,
            tenant_id=tenant.id,
            agent_uuid=agent_uuid,
        )

    assert raised.value.snapshot.env_sha256 is None, (
        "a session with no .env mounted must record no env hash, so the next bind adds one"
    )
    assert raised.value.snapshot.env_resource_id is None, (
        "the deleted resource must not stay on the snapshot"
    )
    assert raised.value.snapshot.env_file_id is None, "nor the file it mounted"


async def test_env_replacement_leaves_no_env_when_the_agents_last_secret_was_removed(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()

    state = FakeSessionsState(ma=FakeMAState())
    _register_agent(state.ma)
    client = _build_client(state)
    session_id, recorded = await _session_with_env(client, content=b"OLD=1\n")

    result = await _apply(
        client,
        db_session_factory,
        ops=(ReplaceEnvFile(old_resource_id=recorded.env_resource_id, old_file_id=None),),
        session_id=session_id,
        recorded=recorded,
        tenant_id=tenant.id,
        agent_uuid=uuid.uuid4(),
    )

    assert isinstance(result, AppliedOps)
    assert result.snapshot.env_sha256 is None, "an agent with no secrets mounts no .env"
    assert state.resources[session_id] == [], "the old .env must be gone from the session"


async def test_update_defers_as_session_busy_when_ma_refuses_a_running_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """MA's own serialization (capability matrix P2.d): the agent cannot be
    updated mid-turn. That is a wait, not a fault — and whatever applied before
    it must still be reported, or the caller would redo it."""
    tenant = await make_tenant(db_session)
    agent_uuid = uuid.uuid4()
    await new_agent_file(db_session, tenant, agent_id=agent_uuid, key="KEY", content="v")
    await db_session.commit()

    state = FakeSessionsState(ma=FakeMAState())
    _register_agent(state.ma)

    def _running(request: httpx.Request) -> httpx.Response:
        import json

        if request.method == "POST" and re.fullmatch(r"/v1/sessions/[^/]+", request.url.path):
            assert "agent" in json.loads(request.content)
            return httpx.Response(
                400,
                json={
                    "type": "error",
                    "error": {
                        "type": "invalid_request_error",
                        "message": (
                            "Cannot update agent while session is running. "
                            "Send a `user.interrupt` event first."
                        ),
                    },
                },
            )
        raise NotHandled

    client = _build_client(state, before=[_running])
    session_id, recorded = await _session_with_env(client, content=b"OLD=1\n")

    result = await _apply(
        client,
        db_session_factory,
        ops=(
            ReplaceEnvFile(old_resource_id=recorded.env_resource_id, old_file_id=None),
            ReplaceToolsAndMcpServers(),
            RemirrorVaultCredentials(),
        ),
        session_id=session_id,
        recorded=recorded,
        tenant_id=tenant.id,
        agent_uuid=agent_uuid,
    )

    assert isinstance(result, SessionBusy), (
        "a mid-turn refusal must come back as a deferral, not an exception"
    )
    assert result.applied == ("env_file",), (
        "the .env swap ran before the refusal and must be reported as applied"
    )
    assert result.snapshot.env_sha256 is not None, (
        "the partial snapshot must carry the .env that did land"
    )
    assert result.snapshot.tools_sha256 == recorded.tools_sha256, (
        "and must not claim the tools update that MA refused"
    )


async def test_tools_update_leaves_off_a_server_only_another_member_signed_in_to(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A configuration change must not push a personally-connected server back
    onto a session that was created without it — the first `.env` edit of the
    thread's life would otherwise undo the filter."""
    tenant = await make_tenant(db_session)
    agent_uuid = uuid.uuid4()
    connected_account_id = uuid.uuid4()
    bystander_account_id = uuid.uuid4()
    request = await requests_store.create_credential_request(
        db_session,
        token=mint_request_token(),
        kind="mcp_oauth",
        tenant_id=tenant.id,
        agent_id=agent_uuid,
        account_id=connected_account_id,
        target="docs",
        mcp_server_url="https://mcp.example.com/docs",
        requester_platform_user_id="requester-connected",
        channel_id="chan-1",
        expires_at=_NOW + timedelta(minutes=30),
        idempotency_key=uuid.uuid4(),
        target_ma_agent_id=_AGENT_ID,
        target_name="daimon",
        requested_work=None,
    )
    flow = await flows_store.create_flow(
        db_session,
        state="st_" + uuid.uuid4().hex,
        request_token=request.token,
        tenant_id=tenant.id,
        account_id=connected_account_id,
        agent_id=agent_uuid,
        server_name="docs",
        mcp_server_url="https://mcp.example.com/docs",
        redirect_uri="https://d.example/oauth/mcp/callback",
        code_verifier="verifier",
        expires_at=_NOW + timedelta(minutes=10),
    )
    await flows_store.consume_flow(db_session, state=flow.state, now=_NOW)
    await mark_flow_completed(db_session, state=flow.state, now=_NOW)
    await db_session.commit()

    state = FakeSessionsState(ma=FakeMAState())
    _register_agent(state.ma)
    bodies: list[dict[str, Any]] = []

    def _capture(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.count("/") == 3:
            import json

            bodies.append(json.loads(request.content))
        raise NotHandled

    client = _build_client(state, before=[_capture])
    session_id, recorded = await _session_with_env(client, content=b"A=1\n")

    personal = BetaManagedAgentsMCPServerURLDefinition(
        name="docs", type="url", url="https://mcp.example.com/docs"
    )
    daimon = BetaManagedAgentsMCPServerURLDefinition(
        name="daimon-mcp", type="url", url="https://mcp.example/daimon"
    )
    agent = _agent(mcp_servers=[personal, daimon])

    result = await _apply(
        client,
        db_session_factory,
        ops=(ReplaceToolsAndMcpServers(),),
        session_id=session_id,
        recorded=recorded,
        tenant_id=tenant.id,
        agent_uuid=agent_uuid,
        agent=agent,
        account_id=bystander_account_id,
    )

    assert isinstance(result, AppliedOps), "an idle session accepts the agent update"
    sent = [b for b in bodies if "agent" in b][0]["agent"]
    assert [s["name"] for s in sent["mcp_servers"]] == ["daimon-mcp"], (
        "the update carries the caller's server list, not the agent's"
    )
    assert result.snapshot.mcp_servers_sha256 == hash_mcp_servers([daimon]), (
        "and the snapshot hashes what the session now runs, or the next turn re-applies"
    )


async def test_suppressed_update_matches_desired_snapshot(monkeypatch: pytest.MonkeyPatch) -> None:
    from unittest.mock import AsyncMock, MagicMock

    from daimon.core import session_update_ops
    from daimon.core.session_snapshot import desired_snapshot, session_tools
    from daimon.testing.ma_models import ma_agent

    monkeypatch.setattr(
        session_update_ops,
        "resolve_hidden_mcp_server_names",
        AsyncMock(return_value=frozenset()),
    )
    state = FakeSessionsState(ma=FakeMAState())
    _register_agent(state.ma)
    bodies: list[dict[str, Any]] = []

    def capture(request: httpx.Request) -> httpx.Response:
        import json

        if request.method == "POST" and request.url.path.count("/") == 3:
            bodies.append(json.loads(request.content))
        raise NotHandled

    client = _build_client(state, before=[capture])
    session_id, recorded = await _session_with_env(client, content=b"A=1\n")
    agent = ma_agent(
        id=_AGENT_ID,
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "legacy",
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
                "configs": [],
            }
        ],
        mcp_servers=[{"name": "legacy", "type": "url", "url": "https://mcp.example/legacy"}],
    )
    result = await apply_update_ops(
        client,
        MagicMock(),
        ops=(ReplaceToolsAndMcpServers(),),
        session_id=session_id,
        recorded=recorded,
        agent=agent,
        tenant_id=uuid.uuid4(),
        agent_uuid=uuid.uuid4(),
        account_id=uuid.uuid4(),
        mcp=McpSettings(),
        tool_safety=OPEN_TOOL_SAFETY,
        fernet=None,
        github_fallback_pat=None,
        github_app_id=None,
        github_app_private_key=None,
        legacy_memory_servers=("legacy",),
        now=_NOW,
    )
    desired = desired_snapshot(
        agent,
        hidden_mcp_server_names=frozenset(),
        environment_id=_ENV_ID,
        env_sha256=recorded.env_sha256,
        repo_url=None,
        repo_branch=None,
        memory_store_id=None,
        vault_id=None,
        tool_safety=OPEN_TOOL_SAFETY,
        legacy_memory_servers=("legacy",),
    )
    expected_tools = session_tools(
        agent,
        frozenset(),
        tool_safety=OPEN_TOOL_SAFETY,
        public_url=None,
        legacy_memory_servers=("legacy",),
    )
    sent = [b["agent"] for b in bodies if "agent" in b]
    assert len(sent) == 1
    assert sent[0]["tools"] == [tool.model_dump(mode="json") for tool in expected_tools]
    assert isinstance(result, AppliedOps)
    assert result.snapshot.tools_sha256 == hash_tools(expected_tools) == desired.tools_sha256
    assert result.snapshot.mcp_servers_sha256 == desired.mcp_servers_sha256


async def test_read_off_keeps_read_in_a_session_that_has_skills(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Skills need the read tool, and Anthropic rejects an update that removes read
    from a session with skills (from 11 Dec 2026). "Read files" turned Off mid-
    conversation must not strip read from a session whose skills stay until `/new`;
    a session already stripped of read gets it back on its next message, then is reused."""
    from unittest.mock import AsyncMock, MagicMock

    from daimon.core import session_update_ops
    from daimon.core.session_snapshot import desired_snapshot, session_tools

    monkeypatch.setattr(
        session_update_ops,
        "resolve_hidden_mcp_server_names",
        AsyncMock(return_value=frozenset()),
    )
    toolset_tools: list[dict[str, Any]] = [
        {
            "type": "agent_toolset_20260401",
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            "configs": [],
        }
    ]
    skills = [{"type": "anthropic", "skill_id": "xlsx", "version": "latest"}]
    state = FakeSessionsState(ma=FakeMAState())
    _register_agent(state.ma)
    state.ma.agents[_AGENT_ID].update({"tools": toolset_tools, "skills": skills})
    bodies: list[dict[str, Any]] = []

    def capture(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.count("/") == 3:
            import json

            bodies.append(json.loads(request.content))
        raise NotHandled

    client = _build_client(state, before=[capture])
    session_id, created = await _session_with_env(client, content=b"A=1\n")
    agent = ma_agent(id=_AGENT_ID, tools=toolset_tools, skills=skills)
    read_off = SessionToolset(builtins={"read": False})
    # As recorded before this rule: Read files Off had already stripped read.
    stripped = session_tools(
        agent, frozenset(), tool_safety=OPEN_TOOL_SAFETY, public_url=None, toolset=read_off
    )
    recorded = created.model_copy(update={"tools_sha256": hash_tools(stripped)})
    desired = desired_snapshot(
        agent,
        hidden_mcp_server_names=frozenset(),
        environment_id=_ENV_ID,
        env_sha256=recorded.env_sha256,
        repo_url=None,
        repo_branch=None,
        memory_store_id=None,
        vault_id=None,
        tool_safety=OPEN_TOOL_SAFETY,
        toolset=read_off,
    )
    decision = decide_session_compatibility(
        recorded=recorded, desired=desired, capabilities=DEFAULT_MA_CAPABILITIES, now=_NOW
    )
    assert isinstance(decision, UpdateInPlace)
    assert ReplaceToolsAndMcpServers() in decision.ops

    result = await apply_update_ops(
        client,
        MagicMock(),
        ops=(ReplaceToolsAndMcpServers(),),
        session_id=session_id,
        recorded=recorded,
        agent=agent,
        tenant_id=uuid.uuid4(),
        agent_uuid=uuid.uuid4(),
        account_id=uuid.uuid4(),
        mcp=McpSettings(),
        tool_safety=OPEN_TOOL_SAFETY,
        fernet=None,
        github_fallback_pat=None,
        github_app_id=None,
        github_app_private_key=None,
        toolset=read_off,
        now=_NOW,
    )

    assert isinstance(result, AppliedOps)
    (sent,) = [b["agent"]["tools"] for b in bodies if "agent" in b]
    assert builtin_enabled(sent, "read") is True
    # Repaired: the next message reuses the session as it is.
    assert isinstance(
        decide_session_compatibility(
            recorded=result.snapshot,
            desired=desired,
            capabilities=DEFAULT_MA_CAPABILITIES,
            now=_NOW,
        ),
        ReuseAsIs,
    )
    # A session without skills still loses read at once.
    assert not builtin_enabled(
        cast(
            Any,
            [
                t.model_dump(mode="json")
                for t in session_tools(
                    agent,
                    frozenset(),
                    tool_safety=OPEN_TOOL_SAFETY,
                    public_url=None,
                    toolset=read_off,
                )
            ],
        ),
        "read",
    )


async def test_a_routed_session_keeps_the_router_and_renews_its_record(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An in-place tools update never flips the session's GitHub transport, and
    every bind of a routed session pushes its router record's expiry forward."""
    from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL, github_router_url
    from daimon.core.mcp_vault import GITHUB_ROUTER_SESSION_TTL
    from daimon.core.stores import github_router_sessions
    from pydantic import HttpUrl

    public_url = "https://daimon.example.com/mcp"
    tenant = await make_tenant(db_session)
    await db_session.commit()
    state = FakeSessionsState(ma=FakeMAState())
    _register_agent(state.ma)
    bodies: list[dict[str, Any]] = []

    def _capture(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.count("/") == 3:
            import json

            bodies.append(json.loads(request.content))
        raise NotHandled

    client = _build_client(state, before=[_capture])
    session_id, recorded = await _session_with_env(client, content=b"A=1\n")
    recorded = recorded.model_copy(update={"github_transport": "router"})
    async with db_session_factory.begin() as session:
        record, _ = await github_router_sessions.create(
            session,
            tenant_id=tenant.id,
            agent_id=uuid.uuid4(),
            account_id=None,
            expires_at=_NOW,
            ma_session_id=session_id,
        )
    agent = _agent(
        mcp_servers=[
            BetaManagedAgentsMCPServerURLDefinition(
                name="github", type="url", url=GITHUB_COPILOT_MCP_URL
            )
        ]
    )

    result = await apply_update_ops(
        client,
        db_session_factory,
        ops=(ReplaceToolsAndMcpServers(),),
        session_id=session_id,
        recorded=recorded,
        agent=agent,
        tenant_id=tenant.id,
        agent_uuid=uuid.uuid4(),
        account_id=uuid.uuid4(),
        mcp=McpSettings(public_url=HttpUrl(public_url)),
        tool_safety=OPEN_TOOL_SAFETY,
        fernet=None,
        github_fallback_pat=None,
        github_app_id=None,
        github_app_private_key=None,
        now=_NOW,
    )

    assert isinstance(result, AppliedOps)
    (sent,) = [body["agent"] for body in bodies if "agent" in body]
    assert sent["mcp_servers"] == [
        {"name": "github", "type": "url", "url": github_router_url(public_url)}
    ]
    assert result.snapshot.github_transport == "router"
    async with db_session_factory() as session:
        renewed = await github_router_sessions.get(session, router_session_id=record.id)
    assert renewed is not None
    assert renewed.expires_at == _NOW + GITHUB_ROUTER_SESSION_TTL


@pytest.mark.parametrize(
    ("vault_id", "server_url", "shared", "synced"),
    [
        (None, "https://notion.example/mcp", False, False),
        # A shared thread never gets a vault for signed servers, so it is not replaced for one.
        (None, "https://daimon.example/mcp-identity/crm", True, False),
        ("vlt_mine", "https://daimon.example/mcp", False, False),
        ("vlt_mine", "https://daimon.example/mcp-identity/crm", False, False),
        ("vlt_mine", "https://notion.example/mcp", False, True),
    ],
    ids=["no-vault", "shared-no-vault", "own-mcp-only", "relay-only", "external-connector"],
)
async def test_the_vault_mirror_runs_only_for_a_vault_and_an_external_connector(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    vault_id: str | None,
    server_url: str,
    shared: bool,
    synced: bool,
) -> None:
    """A reused session with nothing external to mirror makes no Anthropic vault calls."""
    from cryptography.fernet import Fernet, MultiFernet
    from daimon.core import session_update_ops
    from pydantic import HttpUrl, SecretStr

    tenant = await make_tenant(db_session)
    await db_session.commit()
    state = FakeSessionsState(ma=FakeMAState())
    _register_agent(state.ma)
    client = _build_client(state)
    session_id, recorded = await _session_with_env(client, content=b"A=1\n")
    calls: list[str] = []

    async def sync(*_args: object, **_kwargs: object) -> None:
        calls.append("sync")

    async def refresh(*_args: object, **_kwargs: object) -> frozenset[str]:
        calls.append("refresh")
        return frozenset({server_url})

    monkeypatch.setattr(session_update_ops, "sync_agent_mcp_credentials", sync)
    monkeypatch.setattr(session_update_ops, "refresh_mounted_mcp_vaults", refresh)
    agent = _agent(
        mcp_servers=[
            BetaManagedAgentsMCPServerURLDefinition(name="srv", type="url", url=server_url)
        ]
    )

    await apply_update_ops(
        client,
        db_session_factory,
        ops=(RemirrorVaultCredentials(),),
        session_id=session_id,
        recorded=recorded.model_copy(update={"vault_id": vault_id}),
        agent=agent,
        tenant_id=tenant.id,
        agent_uuid=uuid.uuid4(),
        account_id=uuid.uuid4(),
        mcp=McpSettings(
            public_url=HttpUrl("https://daimon.example/mcp"), jwt_secret=SecretStr("s" * 32)
        ),
        tool_safety=OPEN_TOOL_SAFETY,
        fernet=MultiFernet([Fernet(Fernet.generate_key())]),
        github_fallback_pat=None,
        github_app_id=None,
        github_app_private_key=None,
        now=_NOW,
        shared_owner=uuid.uuid4() if shared else None,
    )

    assert ("sync" in calls) is synced


@pytest.mark.usefixtures("db_clean")
@pytest.mark.parametrize(
    ("mounted", "address"),
    [
        pytest.param(True, "https://example.test/mcp/connectors/receiver", id="withdrawn"),
        pytest.param(True, "https://EXAMPLE.test:443/mcp/connectors/receiver", id="alias"),
        pytest.param(False, "https://example.test/mcp-identity/receiver", id="ordinary"),
    ],
)
async def test_remirror_excludes_original_receiver_addresses(
    db_committing_engine: AsyncEngine,
    mounted: bool,
    address: str,
) -> None:
    sessionmaker = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessionmaker.begin() as db:
        tenant = await make_tenant(db, workspace_id="workspace-1", id=uuid.UUID(int=4))
        account = await make_account(db, tenant=tenant, id=uuid.UUID(int=5))
    from daimon.core.mcp_auth import receiver_session_token_label

    agent_id = uuid.UUID(int=1)
    grant = str(uuid.UUID(int=2))
    receiver = "https://example.test/mcp/connectors/receiver"
    ordinary = "https://example.test/mcp-identity/ordinary"
    session = ma_session(
        id="sess_example",
        metadata={"daimon_chat_session_id": grant},
        vault_ids=["vlt_relay", "vlt_caller"],
    )
    recorded = snapshot_from_created_session(
        session,
        env_sha256=None,
        env_file_id=None,
        repo_token_issued_at=None,
        vault_id="vlt_caller",
        sent_skills=(),
    )
    if mounted:
        recorded = SessionSnapshot.model_validate(
            {
                **recorded.model_dump(),
                "receiver_only": True,
                "receiver_vault_id": "vlt_caller",
                "has_declared_receiver": True,
                "declared_receivers": (
                    DeclaredReceiver(
                        name="receiver",
                        digest="digest-example",
                        local_url=receiver,
                        channel_scoped=False,
                    ),
                ),
            }
        )

    ordinary_slot = {
        "id": "vcrd_ordinary",
        "type": "vault_credential",
        "display_name": None,
        "vault_id": "vlt_relay",
        "auth": {"type": "static_bearer", "mcp_server_url": ordinary},
        "metadata": {
            "daimon_chat_identity": str(agent_id),
            "daimon_chat_relay": "true",
            "daimon_relay_agent_name": "agent-1",
            "daimon_chat_expires_at": "2026-09-13T11:00:00+00:00",
        },
    }
    receiver_slot = {
        "id": "vcrd_receiver",
        "type": "vault_credential",
        "display_name": None,
        "vault_id": "vlt_caller" if mounted else "vlt_relay",
        "auth": {"type": "static_bearer", "mcp_server_url": address},
        "metadata": (
            {
                "daimon_chat_session": grant,
                "daimon_chat_identity": str(agent_id),
                "daimon_session_kind": "room",
                "daimon_receiver_name": "receiver",
            }
            if mounted
            else {}
        ),
    }
    calls: list[tuple[str, str]] = []
    created_urls: list[str] = []
    relay_path = "/v1/vaults/vlt_relay/credentials"

    def reply(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        calls.append((request.method, path))
        match request.method, path:
            case "GET", "/v1/sessions/sess_example":
                return httpx.Response(200, json=session.model_dump(mode="json"))
            case "GET", "/v1/vaults/vlt_caller/credentials":
                return httpx.Response(
                    200, json={"data": [receiver_slot] if mounted else [], "next_page": None}
                )
            case "GET", "/v1/vaults/vlt_relay/credentials":
                return httpx.Response(
                    200,
                    json={
                        "data": [ordinary_slot] if mounted else [ordinary_slot, receiver_slot],
                        "next_page": None,
                    },
                )
            case "POST", "/v1/vaults/vlt_caller/credentials/vcrd_receiver":
                assert json.loads(request.content)["metadata"]["daimon_receiver_name"] == "receiver"
                return httpx.Response(200, json=receiver_slot)
            case "POST", "/v1/vaults/vlt_relay/credentials/vcrd_ordinary":
                return httpx.Response(200, json=ordinary_slot)
            case "POST", "/v1/vaults/vlt_relay/credentials":
                created_urls.append(json.loads(request.content)["auth"]["mcp_server_url"])
                return httpx.Response(200, json={"id": "vcrd_new"})
        raise AssertionError(f"unexpected request: {request.method} {path}")

    agent = _agent(
        mcp_servers=[
            BetaManagedAgentsMCPServerURLDefinition(name="ordinary", type="url", url=ordinary),
            BetaManagedAgentsMCPServerURLDefinition(name="receiver", type="url", url=address),
        ],
    )
    async with build_fake_anthropic(reply) as client:
        result = await apply_update_ops(
            client,
            sessionmaker,
            ops=(),
            session_id=session.id,
            recorded=recorded,
            agent=agent,
            tenant_id=tenant.id,
            agent_uuid=agent_id,
            account_id=account.id,
            mcp=McpSettings(public_url="https://example.test/mcp", jwt_secret=SecretStr("s" * 32)),
            tool_safety=OPEN_TOOL_SAFETY,
            fernet=None,
            github_fallback_pat=None,
            github_app_id=None,
            github_app_private_key=None,
            now=_NOW,
        )

    assert created_urls == ([] if mounted else [address]), (
        "only ordinary refresh may add the address"
    )
    expected_calls = [
        ("GET", "/v1/sessions/sess_example"),
        ("GET", relay_path),
        ("GET", relay_path),
        ("POST", f"{relay_path}/vcrd_ordinary"),
        ("GET", "/v1/vaults/vlt_caller/credentials"),
        ("GET", "/v1/vaults/vlt_caller/credentials"),
    ]
    if mounted:
        expected_calls = [
            expected_calls[0],
            ("GET", "/v1/vaults/vlt_caller/credentials"),
            ("GET", "/v1/vaults/vlt_caller/credentials"),
            ("POST", "/v1/vaults/vlt_caller/credentials/vcrd_receiver"),
            *expected_calls[1:4],
        ]
    else:
        expected_calls.insert(4, ("POST", relay_path))
    assert calls == expected_calls, "renew the ordinary sibling and retrieve the session once"
    assert isinstance(result, AppliedOps), "refresh should succeed"
    assert result.snapshot == recorded, "refresh should preserve the recorded snapshot"
    async with sessionmaker() as db:
        rows = await list_mcp_tokens(db, now=_NOW, tenant_id=tenant.id, include_inactive=True)
    ordinary_rows = [row for row in rows if row.label == f"vault-chat:{row.jti}"]
    assert len(ordinary_rows) == 1
    assert len(rows) == (2 if mounted else 1)
    if mounted:
        (scoped,) = [row for row in rows if row not in ordinary_rows]
        assert scoped.label == receiver_session_token_label(scoped.jti)


@pytest.mark.parametrize("extra_path", ["pack-14", "../mcp/connectors/reports"])
async def test_relay_vault_renews_on_agent_edits(
    committing_sessionmaker,
    monkeypatch,
    extra_path,
):
    from daimon.core.config import SignedIdentityServer
    from daimon.core.door_comparison import relay_scope_clear
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.mcp_identity import relay_url
    from daimon.core.mcp_vault import RELAY_GRANT_METADATA_KEY, RELAY_SESSION_METADATA_KEY
    from daimon.core.relay_scope import scoped_relay_names

    from .test_session_preparation import _receiver_creation_world

    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, management=True, packs=14
    )
    settings = deps.settings
    public_url = str(settings.mcp.public_url)
    root = create.args[1].agent
    tenant_id = create.keywords["tenant_id"]
    account_id = create.keywords["session_account_id"]
    extra = BetaManagedAgentsMCPServerURLDefinition(
        name="pack-extra", type="url", url=relay_url(public_url, extra_path)
    )
    ordinary = extra_path == "pack-14"
    if ordinary:
        settings.mcp_identity.servers.append(
            SignedIdentityServer(
                name=extra_path,
                url="https://service.example/pack-extra",
                issuer="example",
                audience=extra_path,
                channel_scoped=False,
            )
        )

    try:
        created = await create()
        session_id = created.ma_session_id
        relay_vault = transport.state.sessions[session_id].vault_ids[0]

        def slots(vault):
            return {
                slot["auth"]["mcp_server_url"]: slot["metadata"]
                for slot in vaults.credentials[vault]
            }

        original = slots(relay_vault)
        expiry = datetime.fromisoformat(next(iter(original.values()))["daimon_chat_expires_at"])
        now = expiry - timedelta(minutes=1 if ordinary else 55)

        async def edit(agent, snapshot):
            result = await apply_update_ops(
                deps.anthropic,
                committing_sessionmaker,
                ops=(ReplaceToolsAndMcpServers(),),
                session_id=session_id,
                recorded=snapshot,
                agent=agent,
                tenant_id=tenant_id,
                agent_uuid=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id),
                account_id=account_id,
                mcp=settings.mcp,
                tool_safety=OPEN_TOOL_SAFETY,
                fernet=None,
                github_fallback_pat=None,
                github_app_id=None,
                github_app_private_key=None,
                now=now,
            )
            assert isinstance(result, AppliedOps)
            return result.snapshot

        agent = root.model_copy(update={"mcp_servers": [*root.mcp_servers, extra]})
        updated = await edit(agent, created.snapshot)
        after = slots(relay_vault)
        assert set(after) == {*original, extra.url}
        for metadata in after.values():
            assert metadata[RELAY_GRANT_METADATA_KEY] == updated.chat_session_id
            assert metadata[RELAY_SESSION_METADATA_KEY] == str(created.mapping_id)
        assert scoped_relay_names(
            [extra.url], public_url=public_url, unscoped=settings.mcp_identity.unscoped_names
        ) == (() if ordinary else (extra_path,))
        assert (
            relay_scope_clear(settings, updated, agent, transport.state.sessions[session_id])
            is ordinary
        )

        sent = [s["url"] for s in transport.updates[-1]["agent"]["mcp_servers"]]
        assert extra.url in sent
        if ordinary:
            for address, prior in original.items():
                assert after[address]["daimon_chat_jti"] != prior["daimon_chat_jti"]
            await edit(root, updated)
            sent = [s["url"] for s in transport.updates[-1]["agent"]["mcp_servers"]]
            assert extra.url not in sent
        assert extra.url in slots(relay_vault)
    finally:
        await deps.anthropic.close()
