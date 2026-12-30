"""Contained calls use the same live policy at every MCP entrance."""

from __future__ import annotations

import ast
import uuid
from datetime import UTC, datetime, timedelta
from itertools import product
from pathlib import Path

import httpx
import jwt
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.auth.verifier import CONTAINED_GRANT_KEY, DaimonJWTVerifier
from daimon.adapters.mcp.contained_access import (
    admits_claims,
    admits_identity,
    admits_skill_identity,
)
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core._models import (
    AgentDaimonToolAllowlist,
    ChannelSkill,
    Connection,
    ConnectionApproval,
    McpToken,
    SelfHostedAgentRecord,
    TaskContinuation,
    Watch,
    WatchFiring,
)
from daimon.core.config import McpIdentitySettings, McpSettings
from daimon.core.connector_relay import relay_url
from daimon.core.contained_run import (
    _KINDS,  # pyright: ignore[reportPrivateUsage]
    ContainedClaim,
    ContainedGrant,
    RunIdentity,
    parse_contained_claim,
    verified_grant,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import bind_execution_session, mint_agent_mcp_token
from daimon.core.routine_approval import revision_now
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores.accounts import set_role
from daimon.core.stores.channel_skills import add_channel_skill
from daimon.core.stores.connections import create_connection
from daimon.core.stores.domain import Role
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.stores.routines import get_routine
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import create_origin
from daimon.core.stores.watches import set_watch_control
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn_origin import execution_origin
from daimon.testing.asgi import mcp_session
from daimon.testing.builders import new_routine, new_routine_execution, set_routine_private
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma import no_agents
from daimon.testing.shared_helpers import door_settings
from daimon.testing.watch_fixtures import install_poll_ports
from mux.contracts.ids import ModelRef, Scope, SkillRef
from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
from pydantic import HttpUrl, SecretStr
from sqlalchemy import delete, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_SECRET = b"c" * 32
_MCP = Path(__file__).parents[2] / "adapters/mcp/daimon/adapters/mcp"


def _bearer_routes() -> tuple[str, ...]:
    tree = ast.parse((_MCP / "server.py").read_text())
    declared = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not node.args:
            continue
        if (
            isinstance(node.func, ast.Attribute)
            and node.func.attr == "add_route"
            or isinstance(node.func, ast.Name)
            and node.func.id == "Route"
        ):
            path = node.args[0]
            declared.add(path.value if isinstance(path, ast.Constant) else ast.unparse(path))
    nonbearer = {
        "/web/daimon-face.png",
        "/uploads/{token}",
        "/helper-files/{token}/{name}",
        "/skill-files/{token}",
        "/coding-keys/claim",
        "/healthz",
        "/readyz",
        "/avatars/{token}/{sha12}.png",
        "/webhooks/stripe",
        "/billing/success",
        "/billing/cancel",
        "/oauth/slack/install",
        "/oauth/slack/callback",
        "/oauth/slack/connect",
        "/oauth/mcp/start",
        "/oauth/mcp/callback",
        "/oauth/microsoft/start",
        "/oauth/microsoft/callback",
        "/oauth/github/connect/{token}",
        "/oauth/github/callback",
        "/oauth/github/setup",
        "/oauth/github/confirm",
        "/oauth/github/link/platform-callback",
        "/oauth/github/link/{token}",
        "/webhooks/github",
        "/slack/file/{token}",
    }
    return tuple(sorted({"/mcp", *(declared - nonbearer)}))


_ROUTES = _bearer_routes()
_UNAVAILABLE = {
    "/billing/checkout": "the checkout route is absent without billing credentials; it accepts human keys only",
    "GITHUB_ROUTER_ROUTE": "the router route is absent without a configured router client and key",
}
_EXERCISED = {
    "/mcp",
    "/bundles",
    "RELAY_ROUTE",
    "RELAY_ROUTE + '/'",
    "prefix + CONNECTOR_ROUTE",
    "EVAL_MCP_ROUTE",
    *_UNAVAILABLE,
}


def _entrance_rows() -> list[pytest.ParameterSet]:
    rows = []
    for route, kind, admin in product(_ROUTES, _KINDS, (False, True)):
        marks = [pytest.mark.skip(reason=_UNAVAILABLE[route])] if route in _UNAVAILABLE else []
        rows.append(
            pytest.param(
                route,
                kind,
                admin,
                marks=marks,
                id=f"{route}-{kind}-{'admin' if admin else 'owner'}",
            )
        )
    return rows


def _session_snapshot(agent_id: str, session_id: str) -> SessionSnapshot:
    return SessionSnapshot(
        ma_agent_id=agent_id,
        model_id="claude-sonnet-5",
        system_sha256="sys",
        skills_sha256="skills",
        environment_id="env",
        repo_url=None,
        repo_branch=None,
        memory_store_id="memory",
        vault_id="vault",
        tools_sha256="tools",
        mcp_servers_sha256="mcp",
        env_sha256="env",
        env_file_id="file",
        env_resource_id="resource",
        agent_version=1,
        agent_name="bound",
        chat_session_id=session_id,
    )


async def _watch_run(
    session: AsyncSession, tenant_id: uuid.UUID, account_id: uuid.UUID, platform: str, now: datetime
) -> tuple[uuid.UUID, str, uuid.UUID]:
    await install_poll_ports(session)
    await set_watch_control(session, scope="global", enabled=True)
    key, origin_id = uuid.uuid4(), uuid.uuid4()
    scope, session_id = f"dm:{key}", str(origin_id)
    watch = Watch(
        tenant_id=tenant_id,
        owner_account_id=account_id,
        owner_external_id="42",
        platform=platform,
        parent_channel_id="dm:source",
        thread_id="dm:source",
        agent_id="dm_agent_bound",
        agent_name="bound",
        session_id=None,
        delivery="dm",
        instructions="Report changes.",
        producer=f"poll:{uuid.uuid4()}",
        page_id=uuid.uuid4(),
        source="poll",
        source_state={"tool": "read_thread", "arguments": {"thread_id": "other"}},
        rule={"projection": ".rows", "kind": "change"},
        expires_at=now + timedelta(minutes=5),
    )
    session.add(watch)
    await session.flush()
    wake = TaskContinuation(
        tenant_id=tenant_id,
        attended=False,
        platform=platform,
        parent_channel_id="dm:source",
        thread_id="dm:source",
        requester_account_id=account_id,
        requester_external_user_id="42",
        target_ma_agent_id="dm_agent_bound",
        target_name="bound",
        requested_work=None,
        reason="watch_report",
        idempotency_key=key,
    )
    session.add(wake)
    await session.flush()
    session.add(
        WatchFiring(
            wake_key=key,
            watch_id=watch.id,
            revision=1,
            generation=0,
            events=[],
            omitted=0,
            delivery_thread_id=None,
            delivery_session_id=session_id,
        )
    )
    await create_thread_session(
        session,
        tenant_id=tenant_id,
        platform=platform,
        thread_id=scope,
        account_id=account_id,
        ma_session_id=session_id,
        ma_agent_id="dm_agent_bound",
        channel_id=scope,
        effective_config=_session_snapshot("dm_agent_bound", session_id),
    )
    await create_origin(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        platform=platform,
        parent_channel_id=scope,
        thread_id=scope,
        responder_ma_agent_id="dm_agent_bound",
        responder_name="bound",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        expires_at=now + timedelta(minutes=5),
        now=now,
        sender_foreign=False,
        shared_channel=False,
        attended=False,
        origin_id=origin_id,
    )
    await session.flush()
    return wake.id, scope, origin_id


@pytest.mark.parametrize("route,kind,admin", _entrance_rows())
async def test_real_contained_credential_at_each_bearer_route(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    route: str,
    kind: str,
    admin: bool,
) -> None:
    assert route in _EXERCISED, f"classify the new bearer route {route}"
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    settings = door_settings("records").model_copy(
        update={
            "mcp": McpSettings(
                jwt_secret=SecretStr(_SECRET.decode()), public_url=HttpUrl("https://x/mcp")
            )
        }
    )
    now = datetime.now(UTC)
    origin_id = None
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=tenant.platform, external_id="42", tenant=tenant, account=account
        )
        if admin:
            await set_role(session, account.id, Role.ADMIN)
        agent_id = "agent_one" if kind == "private_job" else "dm_agent_bound"
        if kind == "private_job":
            routine = await new_routine(
                session, tenant, agent_id=agent_id, created_by_user_id="42", destination_kind="dm"
            )
            await set_routine_private(session, routine.id)
            live = await get_routine(session, routine.id, tenant_id=tenant.id)
            assert live is not None
            run_id = await new_routine_execution(
                session,
                tenant_id=tenant.id,
                routine_id=routine.id,
                revision=await revision_now(session, live),
                expires_at=now + timedelta(minutes=5),
            )
            channel = "dm:contained-run"
            grant = ContainedGrant(
                kind,
                frozenset({"now"}),
                frozenset(),
                (),
                (),
                (),
                agent_id,
                str(settings.mcp.public_url),
            )
        else:
            run_id, channel, origin_id = await _watch_run(
                session, tenant.id, account.id, tenant.platform, now
            )
            source_url = "https://records.example.test/mcp"
            spec = AgentSpec(
                name="bound",
                model=ModelRef(provider="selfhosted", id="model"),
                tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
                mcp_servers=(MCPConnection(name="records", url=source_url),),
            )
            session.add(
                SelfHostedAgentRecord(
                    id=agent_id,
                    tenant_id=tenant.id,
                    name=spec.name,
                    spec=spec.model_dump(mode="json"),
                    skill_attachments=[],
                    revision=1,
                    created_at=now,
                    updated_at=now,
                    archived_at=None,
                )
            )
            await create_connection(
                session,
                tenant_id=tenant.id,
                key="records",
                name="Records",
                url=source_url,
                sign_in="signed",
                signed_server="records",
                added_by=account.id,
                preapproved=True,
            )
            grant = ContainedGrant(
                kind,
                frozenset(),
                frozenset(),
                (),
                (("records", str(relay_url(str(settings.mcp.public_url), "records"))),),
                (("records", frozenset({"get_summary"})),),
                agent_id,
                str(settings.mcp.public_url),
                (("records", source_url),),
            )
        derived = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id)
        token = await mint_agent_mcp_token(
            session,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=derived,
            label="turn",
            secret=_SECRET,
            now=now,
            ttl_days=120 / 86400,
            chat_execution=True,
            surface="provider_turn",
            platform=tenant.platform,
            channel_id=channel,
            contained_grant=grant,
            contained_id=run_id,
        )
    if origin_id is not None:
        with execution_origin(origin_id):
            token = await bind_execution_session(
                db_session_factory,
                token=token,
                secret=_SECRET,
                scope=Scope(
                    tenant_id=str(tenant.id),
                    account_id=str(account.id),
                    principal_id="turn",
                    authorization_id="turn",
                ),
                agent_id=derived,
                now=now,
            )
    access = await DaimonJWTVerifier(secret=_SECRET, sessionmaker=db_session_factory).verify_token(
        token
    )
    assert access is not None, "the owner's contained place must not get admin_required"
    verified = access.claims[CONTAINED_GRANT_KEY]
    assert isinstance(verified, ContainedGrant)
    assert verified.binding is not None and verified.binding.platform == tenant.platform
    assert verified.binding.channel_id == channel
    app = create_mcp_app(settings=settings, sessionmaker=db_session_factory, anthropic=no_agents())
    listing = await mcp_session(app, token=token, method="tools/list")
    names = {item["name"] for item in listing["result"]["tools"]}
    assert names == ({"now"} if kind == "private_job" else set())
    if route == "/mcp":
        result = await mcp_session(
            app, token=token, method="tools/call", params={"name": "now", "arguments": {}}
        )
        assert result["result"]["isError"] is (kind != "private_job")
        return
    path, method, status = {
        "/bundles": ("/bundles", "PUT", 403),
        "EVAL_MCP_ROUTE": (f"/eval-mcp/{uuid.uuid4()}/records", "GET", 401),
        "RELAY_ROUTE": ("/mcp-identity/records", "GET", 503),
        "RELAY_ROUTE + '/'": ("/mcp-identity/records/", "GET", 503),
        "prefix + CONNECTOR_ROUTE": ("/mcp/connectors/records", "POST", 200),
    }[route]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://x"
    ) as client:
        response = await client.request(
            method,
            path,
            headers={"Authorization": f"Bearer {token}"},
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
            if route == "prefix + CONNECTOR_ROUTE"
            else None,
        )
    assert response.status_code == status, (route, kind, admin, response.text)
    if route == "prefix + CONNECTOR_ROUTE":
        # The route verifies the row, then the upstream address is unavailable in this app.
        assert response.json()["result"]["tools"] == []


def test_every_entrance_reaches_the_shared_check() -> None:
    seams = (
        ("middleware/capability_gate.py", "on_call_tool", "admits_identity"),
        ("middleware/capability_gate.py", "on_list_tools", "visible_identity"),
        ("tools/connection_use.py", "call", "admits_identity"),
        ("connector_relay.py", "_handle_message", "admits_claims"),
        ("connector_relay.py", "_session_request", "visible_claims"),
    )
    for path, method, check in seams:
        tree = ast.parse((_MCP / path).read_text())
        functions = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.AsyncFunctionDef) and node.name == method
        ]
        assert len(functions) == 1, (path, method)
        assert any(
            isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == check
            for node in ast.walk(functions[0])
        ), (path, method)

    loader = ast.parse((_MCP / "tools/skill_loading.py").read_text())
    [load] = [
        node
        for node in ast.walk(loader)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "load_skill"
    ]
    assert any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "visible_skills_identity"
        for node in ast.walk(load)
    )


@pytest.mark.parametrize("record", [False, True], ids=["kept_elsewhere", "local_record"])
@pytest.mark.parametrize("kind", ["private_job", "future_step"])
async def test_live_grant_refuses_new_tools_lost_authority_and_narrowed_toolset(
    db_session_factory: async_sessionmaker[AsyncSession], record: bool, kind: str
) -> None:
    sessionmaker = db_session_factory
    settings = door_settings("records")
    [door] = settings.mcp_identity.doors
    declaration = door.model_dump(mode="json")
    declaration["channel_scoped"] = False
    settings = settings.model_copy(
        update={"mcp_identity": McpIdentitySettings.model_validate({"servers": [declaration]})}
    )
    agent_id = "dm_agent_exact" if record else "agent_exact"
    connector_url = str(relay_url(str(settings.mcp.public_url), "records"))
    source_url = "https://records.example.test/mcp"
    now = datetime.now(UTC)
    async with sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=tenant.platform, external_id="42", tenant=tenant, account=account
        )
        connector_owner = await make_account(session, tenant=tenant)
        routine = await new_routine(
            session,
            tenant,
            agent_id=agent_id,
            created_by_user_id="42",
            destination_kind="dm",
        )
        await set_routine_private(session, routine.id)
        live = await get_routine(session, routine.id, tenant_id=tenant.id)
        assert live is not None
        execution = await new_routine_execution(
            session,
            tenant_id=tenant.id,
            routine_id=routine.id,
            revision=await revision_now(session, live),
            expires_at=now + timedelta(minutes=5),
        )
        if record:
            spec = AgentSpec(
                name="exact",
                model=ModelRef(provider="selfhosted", id="model"),
                tools=(ToolSpec(name="records", kind="mcp_toolset", permission="auto"),),
                mcp_servers=(
                    MCPConnection(
                        name="records",
                        url=source_url,
                        tool_policy={"allowed_tools": ["summary"]},
                    ),
                ),
            )
            session.add(
                SelfHostedAgentRecord(
                    id=agent_id,
                    tenant_id=tenant.id,
                    name=spec.name,
                    spec=spec.model_dump(mode="json"),
                    skill_attachments=[],
                    revision=1,
                    created_at=now,
                    updated_at=now,
                    archived_at=None,
                )
            )
        derived = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id)
        connection = await create_connection(
            session,
            tenant_id=tenant.id,
            key="records",
            name="Records",
            url=source_url,
            sign_in="signed",
            signed_server="records",
            added_by=connector_owner.id,
            preapproved=False,
        )
        session.add(
            ConnectionApproval(
                connection_id=connection.id,
                account_id=account.id,
                tenant_id=tenant.id,
                approved_at=now,
            )
        )
        grant = ContainedGrant(
            kind,
            frozenset({"now"}),
            frozenset(),
            (),
            (("records", connector_url),),
            (("records", frozenset({"summary"})),),
            agent_id,
            str(settings.mcp.public_url),
            (("records", source_url),),
        )
        token = await mint_agent_mcp_token(
            session,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=derived,
            label="turn",
            secret=_SECRET,
            now=now,
            ttl_days=120 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True,
            surface="provider_turn",
            platform=tenant.platform,
            channel_id="dm:contained-run",
            contained_grant=grant,
            contained_id=execution,
        )
    claims = jwt.decode(token, _SECRET, algorithms=["HS256"])
    claim = ContainedClaim.of(
        grant,
        RunIdentity(
            kind, execution, tenant.id, account.id, agent_id, "dm:contained-run", tenant.platform
        ),
    )
    async with sessionmaker() as session:
        row = await get_mcp_token(session, jti=uuid.UUID(claims["jti"]))
        assert row is not None
        bound = verified_grant(claim, row)
        assert bound is not None
    identity = AuthIdentity(
        account_id=account.id,
        tenant_id=tenant.id,
        role=Role.USER,
        contained_claim=claim,
        contained_grant=bound,
    )
    if kind == "future_step":
        assert not await admits_identity(
            sessionmaker, settings, identity, server=DAIMON_SERVER_NAME, tool="now"
        )
        assert not await admits_claims(
            sessionmaker, settings, claims, server="records", tool="summary"
        )
        return
    assert await admits_identity(
        sessionmaker, settings, identity, server=DAIMON_SERVER_NAME, tool="now"
    )
    assert await admits_claims(
        sessionmaker, settings, claims, server=DAIMON_SERVER_NAME, tool="now"
    )
    assert await admits_identity(sessionmaker, settings, identity, server="records", tool="summary")
    async with sessionmaker.begin() as session:
        await session.execute(
            delete(ConnectionApproval).where(
                ConnectionApproval.connection_id == connection.id,
                ConnectionApproval.account_id == account.id,
            )
        )
    assert not await admits_identity(
        sessionmaker, settings, identity, server="records", tool="summary"
    )
    async with sessionmaker.begin() as session:
        session.add(
            ConnectionApproval(
                connection_id=connection.id,
                account_id=account.id,
                tenant_id=tenant.id,
                approved_at=now,
            )
        )
        row = await session.get(Connection, connection.id)
        assert row is not None
        row.url = "https://different.example.test/mcp"
    assert not await admits_identity(
        sessionmaker, settings, identity, server="records", tool="summary"
    )
    async with sessionmaker.begin() as session:
        row = await session.get(Connection, connection.id)
        assert row is not None
        row.url = source_url
    assert not await admits_identity(
        sessionmaker, settings, identity, server="records", tool="write"
    )
    assert not await admits_identity(
        sessionmaker, settings, identity, server=DAIMON_SERVER_NAME, tool="convert"
    )
    async with sessionmaker.begin() as session:
        row = await session.get(McpToken, uuid.UUID(claims["jti"]))
        assert row is not None
        row.revoked_at = now
    assert not await admits_claims(
        sessionmaker, settings, claims, server=DAIMON_SERVER_NAME, tool="now"
    )
    async with sessionmaker.begin() as session:
        row = await session.get(McpToken, uuid.UUID(claims["jti"]))
        assert row is not None
        row.revoked_at = None
    async with sessionmaker.begin() as session:
        session.add(AgentDaimonToolAllowlist(tenant_id=tenant.id, agent_id=derived, tool_names=[]))
    assert not await admits_identity(
        sessionmaker, settings, identity, server=DAIMON_SERVER_NAME, tool="now"
    )
    async with sessionmaker.begin() as session:
        await set_routine_private(session, routine.id, private=False)
    assert not await admits_claims(
        sessionmaker, settings, claims, server=DAIMON_SERVER_NAME, tool="now"
    )
    async with sessionmaker.begin() as session:
        await set_routine_private(session, routine.id)
        await session.execute(
            delete(AgentDaimonToolAllowlist).where(
                AgentDaimonToolAllowlist.tenant_id == tenant.id,
                AgentDaimonToolAllowlist.agent_id == derived,
            )
        )
        if record:
            local = await session.get(SelfHostedAgentRecord, agent_id)
            assert local is not None
            local.spec = {**local.spec, "metadata": {"daimon_isolated": "true"}}
    assert await admits_identity(
        sessionmaker, settings, identity, server=DAIMON_SERVER_NAME, tool="now"
    ) is (not record)
    switched_off = settings.model_copy(
        update={
            "tool_safety": settings.tool_safety.model_copy(
                update={"enabled": True, "denied": ("records/summary",)}
            )
        }
    )
    assert not await admits_identity(
        sessionmaker, switched_off, identity, server="records", tool="summary"
    )
    async with sessionmaker.begin() as session:
        row = await session.get(Connection, connection.id)
        assert row is not None
        row.withdrawn = True
    assert not await admits_identity(
        sessionmaker, settings, identity, server="records", tool="summary"
    )
    async with sessionmaker.begin() as session:
        row = await session.get(Connection, connection.id)
        assert row is not None
        row.withdrawn = False
        if record:
            local = await session.get(SelfHostedAgentRecord, agent_id)
            assert local is not None
            local.spec = {**local.spec, "mcp_servers": []}
    assert await admits_identity(
        sessionmaker, settings, identity, server="records", tool="summary"
    ) is (not record)
    if record:
        async with sessionmaker.begin() as session:
            await session.execute(
                delete(SelfHostedAgentRecord).where(SelfHostedAgentRecord.id == agent_id)
            )
        assert not await admits_identity(
            sessionmaker, settings, identity, server=DAIMON_SERVER_NAME, tool="now"
        )

    other = ContainedGrant(
        grant.kind,
        frozenset({"convert"}),
        frozenset(),
        (),
        grant.servers,
        grant.connector_reads,
        agent_id,
        grant.own_url,
        grant.definition_urls,
    )
    async with sessionmaker.begin() as session:
        await session.execute(
            update(McpToken)
            .where(McpToken.jti == uuid.UUID(claims["jti"]))
            .values(contained=other.to_record())
        )
    assert not await admits_claims(
        sessionmaker, settings, claims, server=DAIMON_SERVER_NAME, tool="now"
    )
    async with sessionmaker.begin() as session:
        await session.execute(
            update(McpToken).where(McpToken.jti == uuid.UUID(claims["jti"])).values(contained=None)
        )
    assert not await admits_claims(
        sessionmaker, settings, claims, server=DAIMON_SERVER_NAME, tool="now"
    )


@pytest.mark.parametrize("record", [False, True], ids=["kept_elsewhere", "local_record"])
@pytest.mark.parametrize("agent_pin", [False, True], ids=["channel_pin", "agent_pin"])
async def test_skill_load_needs_a_frozen_pin_still_held_at_its_place(
    db_session_factory: async_sessionmaker[AsyncSession], record: bool, agent_pin: bool
) -> None:
    settings = door_settings("records")
    agent_id = "dm_agent_pins" if record else "agent_pins"
    channel_id = "dm:pinned-scope"
    now = datetime.now(UTC)
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=tenant.platform, external_id="42", tenant=tenant, account=account
        )
        routine = await new_routine(
            session,
            tenant,
            agent_id=agent_id,
            created_by_user_id="42",
            destination_kind="dm",
        )
        await set_routine_private(session, routine.id)
        live = await get_routine(session, routine.id, tenant_id=tenant.id)
        assert live is not None
        execution = await new_routine_execution(
            session,
            tenant_id=tenant.id,
            routine_id=routine.id,
            revision=await revision_now(session, live),
            expires_at=now + timedelta(minutes=5),
        )
        if record:
            spec = AgentSpec(
                name="pins",
                model=ModelRef(provider="selfhosted", id="model"),
                skills=(SkillRef(id="guide", version="v1"),) if agent_pin else (),
            )
            session.add(
                SelfHostedAgentRecord(
                    id=agent_id,
                    tenant_id=tenant.id,
                    name=spec.name,
                    spec=spec.model_dump(mode="json"),
                    skill_attachments=[],
                    revision=1,
                    created_at=now,
                    updated_at=now,
                    archived_at=None,
                )
            )
        if not agent_pin:
            await add_channel_skill(
                session,
                tenant_id=tenant.id,
                platform=tenant.platform,
                channel_id=channel_id,
                skill_id="guide",
                version="v1",
                name="Guide",
                owner_agent_name=None,
                actor_account_id=account.id,
            )
        grant = ContainedGrant(
            "private_job",
            frozenset({"load_skill"}),
            frozenset(),
            (("guide", "v1"),),
            (),
            (),
            agent_id,
            str(settings.mcp.public_url),
            definition_skills=(("guide", "v1"),) if agent_pin else (),
        )
        token = await mint_agent_mcp_token(
            session,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id),
            label="turn",
            secret=_SECRET,
            now=now,
            ttl_days=120 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True,
            surface="provider_turn",
            platform=tenant.platform,
            channel_id=channel_id,
            contained_grant=grant,
            contained_id=execution,
        )
    claims = jwt.decode(token, _SECRET, algorithms=["HS256"])
    claim = parse_contained_claim(claims["daimon_contained"])
    assert claim is not None
    async with db_session_factory() as session:
        row = await get_mcp_token(session, jti=uuid.UUID(claims["jti"]))
        assert row is not None
        bound = verified_grant(claim, row)
        assert bound is not None
    identity = AuthIdentity(
        account_id=account.id,
        tenant_id=tenant.id,
        role=Role.USER,
        contained_claim=claim,
        contained_grant=bound,
    )
    assert await admits_skill_identity(
        db_session_factory, settings, identity, skill_id="guide", version="v1"
    )
    assert not await admits_skill_identity(
        db_session_factory, settings, identity, skill_id="new", version="v1"
    )
    async with db_session_factory.begin() as session:
        if agent_pin and record:
            local = await session.get(SelfHostedAgentRecord, agent_id)
            assert local is not None
            local.spec = {**local.spec, "skills": []}
        elif not agent_pin:
            await session.execute(
                delete(ChannelSkill).where(
                    ChannelSkill.tenant_id == tenant.id,
                    ChannelSkill.platform == tenant.platform,
                    ChannelSkill.channel_id == channel_id,
                    ChannelSkill.skill_id == "guide",
                )
            )
            await add_channel_skill(
                session,
                tenant_id=tenant.id,
                platform=tenant.platform,
                channel_id=channel_id,
                skill_id="new",
                version="v1",
                name="New",
                owner_agent_name=None,
                actor_account_id=account.id,
            )
    assert await admits_skill_identity(
        db_session_factory, settings, identity, skill_id="guide", version="v1"
    ) is (agent_pin and not record)
    assert not await admits_skill_identity(
        db_session_factory, settings, identity, skill_id="new", version="v1"
    )
