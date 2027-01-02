"""An OpenAI agent template keeps Daimon's MCP tools with a per-turn credential (J6).

The code-default OpenAI root row carries `template_capabilities: "mcp"`, like
Gemini's. Consent keeps the agent's Daimon MCP toolset; each turn mints one
registered `provider_turn` caller credential in memory. The session's own vault
receives it on the first turn, and every later turn replaces that credential's
secret in place (the session binds its MCP tool to the credential id), then the
turn's end revokes it. Only the HTTP edges are scripted; the MCP server is the
real verifier and middleware.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import jwt
import pytest
from daimon.core.mcp_auth import token_jti
from daimon.core.stores import mux_state
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.turn.prepare import admitted_session_scope, bind_session_impl
from daimon.core.turn.run import run_prepared_turn
from daimon.core.turn.runtime_manifest import read_preparation_counterpart
from daimon.core.turn.runtimes import build_channel_runtime, scope_channel_runtimes
from daimon.testing.eventually import eventually
from daimon.testing.settings_mock import bare_settings
from daimon.testing.turn_fakes import RecordingLifecycle
from mux.contracts.config import ConfigRevision

from ..test_agent_backend import owned as owned
from ..test_signed_evidence import certified_room as certified_room
from .conftest import statement_counts
from .hold_race_support import refuses_a_hold_that_changes_once_the_runtime_is_built
from .test_declared_drop_preparation import NOTHING_SERVED, isolated_params, isolated_tools_of
from .test_declared_drop_preparation import switched_request as switched_request
from .test_gemini_full_source import CUSTOM, UNSEEDED_BUILT_INS, default_skill_bundles
from .test_openai_agent_template import KEY, template_row
from .test_openai_full_source import PARAMS, FullWire
from .test_openai_runtime_transport import clients_for
from .test_template_dm_claims import hosted_claims_from_prepared, hosted_template_mint_case

#: The switch and hand-off tools a copy needs on any provider (ROOT, J1/J6).
HANDOFF_TOOLS = ("fork_agent", "hand_off_task")


@pytest.fixture
def sessions(db_committing_engine, db_clean):
    """The signed room and the provider credential use PostgreSQL's live clock."""
    from sqlalchemy.ext.asyncio import async_sessionmaker

    return async_sessionmaker(db_committing_engine, expire_on_commit=False)


@pytest.fixture
def receiver_clock(monkeypatch):
    from .. import test_signed_evidence

    monkeypatch.setattr(test_signed_evidence, "_NOW", datetime.now(UTC) - timedelta(seconds=3))


@asynccontextmanager
async def handoff_mcp(
    request, extra: tuple[str, ...] = (), *, dm_signing: bool = False
) -> AsyncIterator[object]:
    """The real verifier, identity middleware and agent-chat search at the HTTP edge.

    The tools are offline stubs under their production names: what is checked
    here is that a provider-turn credential is offered and may call them.
    """
    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
    from daimon.adapters.mcp.middleware.mcp_identity import (
        IdentityMiddleware,
        production_agent_id_resolver,
        production_internal_resolver,
        production_is_admin_resolver,
        production_role_resolver,
        production_subject_resolver,
        production_tenant_resolver,
    )
    from daimon.adapters.mcp.search_transform import AgentChatAwareBM25SearchTransform
    from fastmcp import FastMCP

    mcp = FastMCP(
        "source-catalogue",
        auth=DaimonJWTVerifier(
            secret=request.deps.mcp.jwt_secret.get_secret_value().encode(),
            sessionmaker=request.deps.sessionmaker,
            settings=bare_settings().model_copy(update={"features": {"provider_dm_signing": "on"}})
            if dm_signing
            else None,
        ),
    )
    identity = IdentityMiddleware(
        subject_resolver=production_subject_resolver,
        tenant_resolver=production_tenant_resolver,
        role_resolver=production_role_resolver,
        agent_id_resolver=production_agent_id_resolver,
        is_admin_resolver=production_is_admin_resolver,
        internal_resolver=production_internal_resolver,
        sessionmaker=request.deps.sessionmaker,
    )
    mcp.add_middleware(identity)
    from daimon.core.capability_tools import WORKFLOW_STEP_TOOLS

    # The step tools are no chat tools: only a step's credential lists them, by name.
    names = ("describe_agent", *HANDOFF_TOOLS, "request_agent_backend_switch", *extra)
    for name in (*names, *sorted(WORKFLOW_STEP_TOOLS)):

        async def stub() -> str:
            return "offline"

        chat: set[str] = set() if name in WORKFLOW_STEP_TOOLS else {"agent-chat"}
        mcp.tool(stub, name=name, description=f"{name} offline", tags=chat)
    mcp.add_transform(AgentChatAwareBM25SearchTransform(max_results=5, always_visible=[*extra]))
    try:
        yield mcp.http_app()
    finally:
        await identity.drain_audit()


@pytest.fixture
async def source_mcp(switched_request, request):
    callspec = getattr(request.node, "callspec", None)
    params = callspec.params.get("switched_request", {}) if callspec is not None else {}
    async with handoff_mcp(
        switched_request[0],
        isolated_tools_of(request),
        dm_signing=params.get("dm_signing", False),
    ) as app:
        yield app


def serve_skill(router, skill_id: str, data: bytes, version: str = "1") -> None:
    """`skill_id` readable at `version`: an unserved read is a retryable blip."""
    router.add(
        "GET",
        rf"/v1/skills/{skill_id}/versions",
        lambda *_: httpx.Response(
            200,
            json={"data": [{"id": f"version-{skill_id}", "version": version}], "has_more": False},
        ),
    )
    router.add(
        "GET",
        rf"/v1/skills/{skill_id}/versions/version-{skill_id}/content",
        lambda *_: httpx.Response(200, content=data),
    )


def serve_source_skills(router) -> None:
    """The source's custom skills, each readable at version 1."""
    for name, _bundle, _version, data in default_skill_bundles():
        serve_skill(router, f"source-{name}", data)


def bearer(auth: dict[str, object]) -> str:
    token = auth["token"]
    assert isinstance(token, str)
    return token


@pytest.fixture
async def template(switched_request, source_mcp, monkeypatch, tmp_path, request):
    from daimon.core.authz import Place
    from daimon.core.channel_backend import AgentBackendService
    from daimon.core.scope import DeploymentDefault, ScopeContext
    from daimon.core.turn.admission import capture_backend_source
    from daimon.testing.asgi import mcp_session

    param = getattr(request, "param", "gpt-6-luna")
    # {"legacy": True}: consent was given before this deploy's template kept MCP.
    model = param if isinstance(param, str) else param.get("model", "gpt-6-luna")
    legacy = isinstance(param, dict) and param.get("legacy", False)
    # {"shared": True}: the copy answers a shared thread.
    thread_mode = "shared" if isinstance(param, dict) and param.get("shared") else "per_caller"
    # {"relay": True}: the connector relay is on from consent onward.
    relay = isinstance(param, dict) and param.get("relay", False)
    # {"code_default": True}: the operator installed no row; the code default serves.
    code_default = isinstance(param, dict) and param.get("code_default", False)
    request, _, source, actor, accepted, router, *_ = switched_request
    sessions = request.deps.sessionmaker
    router.add_environment_list(request.admission.environment)
    serve_source_skills(router)
    scope = admitted_session_scope(
        request.admission, tenant_id=request.tenant_id, session_id="preparation"
    )
    request = replace(
        request,
        scope=scope,
        admission=replace(
            request.admission,
            origin_channel_id=request.admission.backend_revision.channel.channel_id,
        ),
        now=lambda: datetime.now(UTC),
        deadline=datetime.now(UTC) + timedelta(seconds=60),
        deps=replace(
            request.deps,
            deployment_default=DeploymentDefault(
                agent_name=source.name, environment_name="test-env"
            ),
            turn_runtimes={},
            turn_runtime_factory=build_channel_runtime,
            state_store=PostgresStateStore(sessions),
            **({"settings": bare_settings()} if relay else {}),
        ),
    )
    if relay:
        from daimon.core.features import snapshot

        monkeypatch.setattr(snapshot, "deployment_on", lambda _s, k, _p: k == "mcp_connector_relay")
    if isinstance(param, dict) and param.get("receiver"):
        from daimon.core._models import PlatformPrincipal
        from daimon.core.config import McpIdentitySettings
        from daimon.core.stores.accounts import get_account_with_tenant

        async with sessions.begin() as db:
            identity = await get_account_with_tenant(db, account_id=request.admission.account_id)
            db.add(
                PlatformPrincipal(
                    tenant_id=request.tenant_id,
                    account_id=request.admission.account_id,
                    platform="discord",
                    external_id=request.external_user_id,
                )
            )
        settings = bare_settings().model_copy(
            update={
                "mcp": request.deps.mcp,
                "features": {"mcp_connector_relay": "on"},
                "mcp_identity": McpIdentitySettings.model_validate(
                    {
                        "servers": [
                            {
                                "name": "reports",
                                "audience": "reports",
                                "issuer": "example",
                                "url": "https://receiver.example.com/mcp",
                                "agents": [request.admission.agent.name],
                                "workspaces": [f"discord:{identity.external_id}"],
                                "channel_scoped": False,
                                "door": {"tools": [["read", "read"], ["google_mail_find", "read"]]},
                            }
                        ]
                    }
                ),
            }
        )
        request = replace(request, deps=replace(request.deps, settings=settings))
    wire = FullWire(scope.tenant_id)
    wire.receiver_probe = None
    wire.receiver_http = None

    async def provider_http(call):
        if wire.receiver_probe is not None:
            await wire.receiver_probe(call)
        return wire.handle(call)

    clients = clients_for(monkeypatch, provider_http)

    async def catalogue(call):
        if call.url.host == "receiver.example.com" and wire.receiver_http is not None:
            return wire.receiver_http(call)
        assert call.url.host == "mcp.invalid"
        body = json.loads(call.content)
        if body["method"] == "notifications/initialized":
            return httpx.Response(202)
        result: dict[str, object] = {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "serverInfo": {"name": "offline", "version": "1"},
        }
        if body["method"] == "tools/list":
            token = call.headers["Authorization"].removeprefix("Bearer ")
            result = (await mcp_session(source_mcp, token=token, method="tools/list"))["result"]
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    original = httpx.AsyncClient

    class RouteClient(original):
        def __init__(self, **kwargs):
            if kwargs.get("transport") is None:
                kwargs["transport"] = httpx.MockTransport(catalogue)
            super().__init__(**kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", RouteClient)
    row = template_row(
        scope.tenant_id,
        template_capabilities="mcp",
        configuration_grant={
            "profiles": ["openai.persistent_workspace"],
            "models": ["gpt-6-luna", "gpt-6-astra"],
            "thread_modes": sorted({"per_caller", thread_mode}),
            "requires": {},
        },
    )
    manifest = tmp_path / "runtime.json"
    before = {key: value for key, value in row.items() if key != "template_capabilities"}
    manifest.write_text("[]" if code_default else json.dumps([before if legacy else row]))
    if code_default:
        monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "offline")
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(manifest))
    monkeypatch.setenv(KEY, "offline")

    async def capture_bound_source(actual_source):
        return await capture_backend_source(
            request.deps,
            actual_source,
            context=ScopeContext(
                tenant_id=request.tenant_id,
                account_id=request.admission.account_id,
                platform=request.platform,
                channel_id=request.admission.origin_channel_id,
                thread_id=request.thread_id,
            ),
            subject=actor.subject,
            place=Place(
                channel_id=request.thread_id, parent_channel_id=request.admission.origin_channel_id
            ),
            is_dm=False,
            slack_turn_context_id=None,
            private_dm_id=None,
            external_user_id=request.external_user_id,
        )

    consenting = AgentBackendService(sessions, enabled=True, capture_source=capture_bound_source)
    revision = request.admission.backend_revision
    state = {"expected": accepted.local, "local": 1}

    async def consent(current):
        """Preview and confirm the switch here, as a person on the card would."""
        quote = await consenting.preview(source, "openai", model)
        confirmed = await consenting.set_backend(
            source,
            "openai",
            state["expected"],
            actor,
            model=model,
        )
        state["expected"], state["local"] = confirmed.local, state["local"] + 1
        linked = ConfigRevision.create(
            revision.channel,
            state["local"],
            revision.model_copy(update={"model": model, "thread_mode": thread_mode}),
        )
        async with sessions.begin() as db:
            await mux_state.put_config_revision(
                db, linked, origin="agent", agent_revision=confirmed
            )
        return quote, replace(
            current, admission=replace(current.admission, backend_revision=linked)
        )

    quote, request = await consent(request)
    if legacy:
        manifest.write_text(json.dumps([row]))  # this deploy: the template keeps MCP
    wire.requests.clear()
    yield request, quote, wire, consent
    await request.deps.provider_clients.aclose()
    assert all(client.is_closed() for client in clients)


async def _turn(
    request,
    index,
    *,
    now: Callable[[], datetime] | None = None,
    deadline: datetime | None = None,
):
    clock = now or (lambda: datetime.now(UTC))
    prepared = await bind_session_impl(
        request.deps,
        request.admission,
        tenant_id=request.tenant_id,
        platform=request.platform,
        external_user_id=request.external_user_id,
        thread_id=request.thread_id,
        session_account_id=request.session_account_id,
        reuse_existing=index != 0,
        now=clock,
        deadline=deadline,
    )
    assert prepared.session_ref.provider == "openai"

    async def no_recovery():
        pytest.fail("the template turn changed its admitted source/session")

    outcome = await run_prepared_turn(
        request.deps,
        prepared,
        tenant_id=request.tenant_id,
        platform=request.platform,
        thread_id=request.thread_id,
        external_user_id=request.external_user_id,
        user_message="Use a Daimon tool.",
        lifecycle=RecordingLifecycle(),
        cancel=asyncio.Event(),
        reseed_user_message=no_recovery,
        recovery_lifecycle=lambda _: RecordingLifecycle(),
        operation_key=f"template-mcp:{index}",
        now=clock,
        deadline=deadline,
    )
    assert outcome.state.error is None and not outcome.recovered


async def _prepared_for_dm_mint(request):
    scoped, lookup = scope_channel_runtimes(request)
    selected = await read_preparation_counterpart(scoped)
    return selected, lookup.resolved


def _dm_connection(selected):
    (connection,) = selected.target_spec.mcp_servers
    return connection


@pytest.mark.parametrize(
    "switched_request", [{**PARAMS, "dm_signing": True, "platform": "discord"}], indirect=True
)
@pytest.mark.parametrize(
    "case",
    [
        "off",
        "eligible",
        "no_server",
        "pinned",
        "mismatch",
        "room_turn",
        "room_job",
        "other_platform",
        "wrong_provider",
    ],
)
async def test_hosted_dm_facts_pass_through_openai_template_mint(template, case):
    await hosted_template_mint_case(template, _prepared_for_dm_mint, _dm_connection, case)


_OPENAI_AUTHORED_RECEIVER = {
    "record": True,
    "record_provider": "openai",
    "mcp_servers": [{"type": "url", "name": "daimon-mcp", "url": "https://mcp.invalid/mcp"}],
}


@pytest.mark.usefixtures("receiver_clock")
@pytest.mark.parametrize(
    "switched_request",
    [
        {**PARAMS, "platform": "discord", "receiver_room": True, **variant}
        for variant in (
            {},
            {"private": True},
            _OPENAI_AUTHORED_RECEIVER,
            {**_OPENAI_AUTHORED_RECEIVER, "private": True},
        )
    ],
    indirect=True,
    ids=["claude-room", "claude-private", "openai-room", "openai-private"],
)
@pytest.mark.parametrize("template", [{"receiver": True}], indirect=True)
async def test_openai_live_receiver_discovery(certified_room, template, monkeypatch):
    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
    from daimon.adapters.mcp.connector_relay import CONNECTOR_ROUTE, build_connector_relay
    from daimon.adapters.mcp.door_relay import build_door_handler
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.core._models import PlatformPrincipal
    from daimon.core.authz import Surface
    from daimon.core.discord_admission import DiscordAdmission
    from daimon.core.mcp_identity import IdentitySigner, generate_signing_key
    from daimon.core.stores.direct_messages import DirectMessageRow, start_conversation
    from daimon.core.stores.domain import Role
    from daimon.core.turn_origin import turn_origin
    from sqlalchemy import update
    from starlette.applications import Starlette
    from starlette.routing import Route
    from structlog.testing import capture_logs

    from ..test_signed_evidence import NONVIEWER, _policy, _tie_address
    from .test_run_prepared_turn import with_invocation

    request, _, wire, _ = template
    admission = request.admission
    channel = admission.origin_channel_id
    private = request.thread_id.startswith("dm:")
    admission = with_invocation(
        admission,
        request.tenant_id,
        human=True,
        external_user_id=request.external_user_id,
        channel_id=channel,
        thread_id=request.thread_id,
    )
    if private:
        admission = replace(
            admission,
            grant=replace(admission.grant, surface=Surface.DM, is_dm=True, public_thread=False),
            config=admission.config.model_copy(
                update={"responder_ma_agent_id": admission.agent.id}
            ),
            origin_thread_id=request.thread_id,
            private_dm_id=request.thread_id,
        )
    settings = request.deps.settings
    sessions = request.deps.sessionmaker
    async with sessions.begin() as db:
        await _policy(
            db,
            request.tenant_id,
            attached=("reports",),
        )
    await _tie_address(certified_room)

    discord = DiscordAdmission(settings, sessions)

    async def guild_facts(tenant_id, guild_id, ready_by, _rooms):
        assert tenant_id == request.tenant_id and guild_id == certified_room.raw.guild_id
        return certified_room.live(ready_by=ready_by)

    monkeypatch.setattr(discord, "_read", guild_facts)
    verifier = DaimonJWTVerifier(
        secret=request.deps.mcp.jwt_secret.get_secret_value().encode(), sessionmaker=sessions
    )
    signed_calls = []
    exchanges = []
    tools = ("read", "google_mail_find")
    content = [{"type": "text", "text": "company data"}]
    key = generate_signing_key()

    def receiver_http(http_request):
        import jwt

        body = json.loads(http_request.content)
        method = body["method"]
        exchanges.append(method)
        jwt.decode(
            http_request.headers["Authorization"].removeprefix("Bearer "),
            key.public_key(),
            algorithms=["EdDSA"],
            audience="reports",
            issuer="example",
        )
        if method == "tools/call":
            assert "daimon/audience" in body["params"]["_meta"]
            signed_calls.append(body["params"]["name"])
            result = {"content": content}
        else:
            assert method == "tools/list"
            result = {
                "tools": [{"name": name, "inputSchema": {"type": "object"}} for name in tools],
            }
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    wire.receiver_http = receiver_http
    signer = IdentitySigner(
        key,
        door_names=settings.mcp_identity.door_names,
        doors=settings.mcp_identity.doors,
    )
    relay = build_connector_relay(
        McpRuntime(sessions, request.deps.anthropic, settings, request.deps.deployment_default),
        verifier,
        str(settings.mcp.public_url),
        signed_door=build_door_handler(
            settings=settings,
            discord=discord,
            signer=signer,
            client=request.deps.anthropic,
            sessions=sessions,
        ),
    )
    app = Starlette(routes=[Route("/mcp" + CONNECTOR_ROUTE, relay.handle, methods=["POST"])])
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="https://mcp.invalid",
    ) as receiver:

        async def send(token, method, params=None):
            data = {"jsonrpc": "2.0", "method": method}
            if method != "notifications/initialized":
                data["id"] = 1
            if method == "initialize":
                params = {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": {"name": "OpenAI replay", "version": "1"},
                }
            if params is not None:
                data["params"] = params
            return await receiver.post(
                "/mcp/connectors/reports",
                json=data,
                headers={"Authorization": f"Bearer {token}"},
            )

        async def connect(token):
            initialized = await send(token, "initialize")
            assert initialized.status_code == 200
            assert (await send(token, "notifications/initialized")).status_code == 202

        async def new_connection(token):
            await connect(token)
            listed = await send(token, "tools/list")
            assert listed.status_code == 200
            return [tool["name"] for tool in listed.json()["result"]["tools"]]

        async def no_recovery():
            pytest.fail("the turn changed its admitted source or session")

        call_params = {"name": "read", "arguments": {}}
        kept_tools = []
        for index in range(3):
            message = str(740000000000000100 + index)
            denied = not private and index == 1
            asker = NONVIEWER if denied else request.external_user_id
            turn_admission = admission
            if not private and index:
                # Keep the account-bound session and change its Discord principal
                # for the second turn. The second asker cannot read this room.
                async with sessions.begin() as db:
                    await db.execute(
                        update(PlatformPrincipal)
                        .where(PlatformPrincipal.account_id == admission.account_id)
                        .values(external_id=asker)
                    )
                turn_admission = with_invocation(
                    admission,
                    request.tenant_id,
                    human=True,
                    external_user_id=asker,
                    channel_id=channel,
                    thread_id=request.thread_id,
                )
            if private:
                async with sessions.begin() as db:
                    await start_conversation(
                        db,
                        conversation=DirectMessageRow(
                            platform="discord",
                            route_key=channel,
                            external_user_id=request.external_user_id,
                            tenant_id=request.tenant_id,
                            account_id=admission.account_id,
                            workspace_id=certified_room.raw.guild_id,
                            channel_id=channel,
                            scope_id=request.thread_id,
                            source_url="https://discord.example",
                            source_channel_id=certified_room.caller.room_id,
                            context="",
                            memory_read_only=False,
                            history=[],
                            recent_message_ids=[message],
                            claimed_at=datetime.now(UTC),
                        ),
                    )
            prepared = await bind_session_impl(
                request.deps,
                turn_admission,
                tenant_id=request.tenant_id,
                platform="discord",
                external_user_id=asker,
                thread_id=request.thread_id,
                session_account_id=request.session_account_id,
                reuse_existing=bool(index),
            )
            assert prepared.reused is bool(index)
            assert prepared.hosted_receiver_names == ("reports",)
            before = bearer(wire.vault_credential["auth"])
            if index == 0:
                with capture_logs() as logs:
                    for _ in range(2):
                        assert (await send(before, "initialize")).status_code == 401
                    refused = await send(before, "tools/call", call_params)
                assert not exchanges
                assert refused.json()["result"]["isError"]
                assert [
                    entry["reason"]
                    for entry in logs
                    if entry["event"] == "door.hosted_request_refused"
                ] == [
                    "turn_unbound",
                    "turn_unbound",
                    "turn_unbound",
                ]
            observed = []
            probe_errors = []

            async def probe(
                call,
                *,
                index=index,
                before=before,
                denied=denied,
                observed=observed,
                probe_errors=probe_errors,
            ):
                if call.method != "POST" or not call.url.path.endswith("/events"):
                    return
                try:
                    token = bearer(wire.vault_credential["auth"])
                    assert token != before
                    if denied:
                        assert call_params["name"] in kept_tools
                        upstream_before = len(exchanges)
                        await connect(token)
                        with capture_logs() as logs:
                            refused = await send(token, "tools/call", call_params)
                        assert refused.status_code == 200
                        observed.append(refused.json()["result"]["isError"])
                        assert len(exchanges) == upstream_before
                        assert [
                            entry["reason"]
                            for entry in logs
                            if entry["event"] == "door.hosted_request_refused"
                        ] == ["access"]
                        return
                    # The first turn retries both refused connections. The
                    # third turn replays a provider refresh after an idle gap.
                    for _ in range((2, 0, 1)[index]):
                        observed.append(await new_connection(token))
                    observed.append(await new_connection(token))
                    replied = await send(token, "tools/call", call_params)
                    observed.append(replied.json()["result"])
                except Exception as error:
                    # Complete the fake event stream and surface failures outside
                    # the SDK transport, where the original assertion is visible.
                    probe_errors.append(error)

            wire.receiver_probe = probe
            async with turn_origin(
                sessions,
                tenant_id=request.tenant_id,
                account_id=admission.account_id,
                platform="discord",
                parent_channel_id=channel,
                thread_id=request.thread_id,
                responder_ma_agent_id=admission.agent.id,
                responder_name=admission.agent.name,
                role=Role.USER,
                sender_foreign=False,
                shared_channel=False,
                public_thread=not private,
                own_dm_reach=private,
                platform_channel_id=channel if private else request.thread_id,
                platform_message_id=message,
                direct_mention_message_id=None if private else message,
                direct_mention_user_id=None if private else asker,
                mention_check=lambda: True,
            ):
                outcome = await run_prepared_turn(
                    request.deps,
                    prepared,
                    tenant_id=request.tenant_id,
                    platform="discord",
                    thread_id=request.thread_id,
                    external_user_id=asker,
                    user_message="Use the data server.",
                    lifecycle=RecordingLifecycle(),
                    cancel=asyncio.Event(),
                    reseed_user_message=no_recovery,
                    recovery_lifecycle=lambda _: RecordingLifecycle(),
                    operation_key=f"receiver:{index}",
                    direct_mention_message_id=None if private else message,
                    mention_check=lambda: True,
                )
            assert outcome.state.error is None, outcome.state.error
            if probe_errors:
                raise probe_errors[0]
            offered = list(tools) if private else ["read"]
            if denied:
                assert observed == [True]
            else:
                assert observed == [offered] * (3, 1, 2)[index] + [{"content": content}]
            if index == 0:
                kept_tools.extend(observed[0])
            assert signed_calls == ["read"] * (index + 1 - int(not private and index >= 1))

            # Inspect the relay's revoked-bearer answers separately from the
            # scripted provider connections above.
            ended = bearer(wire.vault_credential["auth"])
            assert (await send(ended, "initialize")).status_code == 200
            with capture_logs() as logs:
                assert (await send(ended, "tools/list")).json()["result"] == {"tools": []}
            assert [entry for entry in logs if entry["event"] == "mcp.token_rejected"] == [
                {"event": "mcp.token_rejected", "log_level": "warning", "reason": "revoked"}
            ]
            assert (await send(ended, "tools/call", call_params)).status_code == 401
        assert len(wire.posts) == 1


async def _revoked(request, token: str) -> bool:
    async with request.deps.sessionmaker() as db:
        row = await get_mcp_token(db, jti=token_jti(token))
    assert row is not None and row.surface == "provider_turn"
    assert str(row.account_id) == request.scope.account_id
    return row.revoked_at is not None


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_consent_keeps_daimon_tools_and_drops_only_what_the_template_lacks(template):
    _, quote, *_ = template
    assert "mcp" not in quote.declared_drops
    assert "memory" in quote.declared_drops
    # Its custom skills fit OpenAI's limits: each attaches; only the unseeded built-ins are lost.
    assert {d for d in quote.declared_drops if d.startswith("skill")} == UNSEEDED_BUILT_INS
    # J6b: its execution tools map to bash in the hosted environment; only web tools
    # (none on this source) would be named losses.
    assert "tools" not in quote.declared_drops


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("template", [{"model": "gpt-6-luna", "receiver": True}], indirect=True)
async def test_a_held_openai_answer_keeps_caller_bound_tools(template):
    from daimon.core.turn.runtime_manifest import capture_preparation_source, preview_source_drops
    from daimon.core.turn_hold import TurnHold

    request, *_ = template
    assert request.admission.origin_channel_id is not None
    settings = (request.deps.settings or bare_settings()).model_copy(
        update={"features": {"host_call_gate": "on"}}
    )
    held = replace(
        request,
        admission=replace(
            request.admission,
            asks_before_publishing=True,
            hold=TurnHold(request.platform, request.admission.origin_channel_id, client=False),
        ),
        deps=replace(request.deps, settings=settings),
    )
    source = await capture_preparation_source(held, fresh=True)
    (represented,) = [item for item in source.representations if item.target.mcp_servers]
    assert represented.carded_publish_tools
    target = preview_source_drops(source, represented.target.model)
    assert "tools" not in target.declared_drops
    assert {server.name for server in target.mcp_servers} == {"daimon-mcp"}


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("template", ["gpt-6-luna"], indirect=True)
async def test_a_read_only_reply_its_caller_gave_no_origin_runs_under_an_attended_one(
    template, source_mcp, monkeypatch
):
    """The origin a read-only provider turn gets of its own (a wizard's submit registers none)
    is not self-hosted's alone: an OpenAI reply runs under it too, its credential still revoked."""
    from daimon.core.turn import run

    request, _, wire, _ = template
    request = replace(request, admission=replace(request.admission, memory_read_only=True))
    made = []
    real = run.provider_origin

    def recorded(*args, **kwargs):
        made.append(kwargs["attended"])
        return real(*args, **kwargs)

    monkeypatch.setattr(run, "provider_origin", recorded)
    await _turn(request, 0)
    assert made == [True], "the origin is attended, as the reply is"
    assert await _revoked(request, bearer(wire.vault_credential["auth"]))


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("template", ["gpt-6-luna", "gpt-6-astra"], indirect=True)
async def test_each_turn_puts_its_own_credential_in_the_session_vault_and_revokes_it(
    template, source_mcp
):
    """J6 e2e: a copy on Luna or Astra keeps Daimon MCP across turns of one session."""
    from daimon.testing.asgi import mcp_session

    request, _, wire, _ = template
    await _turn(request, 0)
    assert len(wire.posts) == 1
    body = wire.posts[0]
    (mcp,) = [tool for tool in body["agent"]["tools"] if tool["type"] == "mcp"]
    assert body["vault_ids"] == ["caller-session-vault"]
    assert mcp["credential_id"] == "caller-mcp-credential"
    assert mcp["transport"]["server_url"] == "https://mcp.invalid/mcp"
    first = bearer(wire.vault_credential["auth"])
    assert first not in json.dumps(body) and "Bearer" not in json.dumps(wire.agent)
    assert await _revoked(request, first), "the turn's end revoked its credential"

    await _turn(request, 1)
    assert len(wire.posts) == 1, "the second turn reuses the session"
    # Every input writes the turn's bearer into the same credential id, in place
    # (the first turn's write repeats the bearer its session was created with).
    tokens = [bearer(rotation["auth"]) for rotation in wire.rotations]  # pyright: ignore[reportArgumentType]
    assert all(set(rotation) == {"auth"} for rotation in wire.rotations)
    assert tokens[0] == first and len(tokens) == 2
    second = tokens[1]
    assert second != first
    assert await _revoked(request, second)

    # What the provider holds during a turn calls Daimon's MCP: the copy's hand-off
    # tools are offered and run. The switch is carded like any gated tool, so the
    # server refuses it here, where this credential has no card.
    live = await live_token(request)
    await offered_and_run(source_mcp, live)
    switched = await mcp_session(
        source_mcp,
        token=live,
        method="tools/call",
        params={"name": "request_agent_backend_switch", "arguments": {}},
    )
    assert "confirmation card" in json.dumps(switched)
    assert switched["result"]["isError"] is True


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_openai_prepared_but_never_run_does_not_renew(template, monkeypatch):
    from daimon.core.turn import template_mcp

    request, _, wire, _ = template
    monkeypatch.setattr(template_mcp, "RENEW_INTERVAL_S", 0.01)
    prepared = await bind_session_impl(
        request.deps,
        request.admission,
        tenant_id=request.tenant_id,
        platform=request.platform,
        external_user_id=request.external_user_id,
        thread_id=request.thread_id,
        session_account_id=request.session_account_id,
        reuse_existing=False,
    )
    token = bearer(wire.vault_credential["auth"])
    try:
        await asyncio.sleep(0.04)
        async with request.deps.sessionmaker() as db:
            row = await get_mcp_token(db, jti=token_jti(token))
        assert row is not None and row.renewed_until is None
    finally:
        assert prepared._finalize is not None  # pyright: ignore[reportPrivateUsage]
        await prepared._finalize()  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_openai_running_turn_is_renewed_at_minute_twenty(template, monkeypatch):
    from daimon.core.mcp_auth import registered_agent_claims_match
    from daimon.core.turn import template_mcp

    request, _, wire, _ = template
    monkeypatch.setattr(template_mcp, "RENEW_INTERVAL_S", 0.01)
    clock = [datetime.now(UTC)]
    seen: list[bool] = []

    async def probe(call) -> None:
        if seen or call.method != "POST" or not call.url.path.endswith("/events"):
            return
        clock[0] += timedelta(minutes=20)
        token = bearer(wire.vault_credential["auth"])
        claims = jwt.decode(token, options={"verify_signature": False})

        async def renewed() -> bool:
            async with request.deps.sessionmaker() as db:
                row = await get_mcp_token(db, jti=token_jti(token))
            return row is not None and registered_agent_claims_match(
                row, claims, now=clock[0], chat_execution=True
            )

        seen.append(await eventually(renewed))

    wire.receiver_probe = probe
    await _turn(
        request,
        0,
        now=lambda: clock[0],
        deadline=clock[0] + timedelta(minutes=40),
    )
    assert seen == [True]


async def offered_and_run(source_mcp, token: str) -> None:
    from daimon.testing.asgi import mcp_session

    for name in ("describe_agent", *HANDOFF_TOOLS):
        called = await mcp_session(
            source_mcp,
            token=token,
            method="tools/call",
            params={"name": "call_tool", "arguments": {"name": name, "arguments": {}}},
        )
        assert not called["result"].get("isError", False), name
        assert "offline" in json.dumps(called), name


async def live_token(request) -> str:
    """A credential exactly as a turn mints it (not yet revoked)."""
    from daimon.core.turn.runtime_manifest import read_preparation_counterpart
    from daimon.core.turn.runtimes import scope_channel_runtimes

    scoped, lookup = scope_channel_runtimes(request)
    selected = await read_preparation_counterpart(scoped)
    (connection,) = selected.target_spec.mcp_servers
    runtime = lookup.resolved
    # OpenAI's host holds the resolver; Gemini's transport carries it.
    resolve = getattr(runtime, "mcp_secrets", None) or (
        runtime.transport_factory(request.admission.backend_revision, request.scope).mcp_secrets
    )
    assert resolve is not None
    return await resolve(request.scope, connection.credential_ref, connection.url)


CONNECTOR_PARAMS = {
    **PARAMS,
    "mcp_servers": [{"type": "url", "name": "linear", "url": "https://mcp.linear.app/mcp"}],
    "tools": [
        *PARAMS["tools"],
        {
            "type": "mcp_toolset",
            "mcp_server_name": "linear",
            "configs": [],
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
        },
    ],
}


@pytest.mark.parametrize("switched_request", [CONNECTOR_PARAMS], indirect=True)
async def test_a_user_connector_drops_only_itself_never_daimon_mcp(template):
    """An agent with its own connector keeps Daimon MCP; the card names the connector."""
    from daimon.core.confirmation import drop_words

    request, quote, wire, _ = template
    assert "mcp_server:linear" in quote.declared_drops
    assert "mcp" not in quote.declared_drops
    assert drop_words(("mcp_server:linear",)) == "its linear connector"
    await _turn(request, 0)
    (body,) = wire.posts
    servers = [tool["server_label"] for tool in body["agent"]["tools"] if tool["type"] == "mcp"]
    assert servers == ["daimon-mcp"], "Daimon MCP stays; the connector never reaches OpenAI"
    assert "mcp.linear.app" not in json.dumps([wire.agent, body])
    # The model is told plainly what this copy can't reach.
    assert "mcp_server:linear" in wire.agent["instructions"]


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("template", [{"legacy": True}], indirect=True)
async def test_a_copy_switched_before_this_deploy_gains_mcp_unasked(template):
    """MCP lost while the template had none comes back on the next turn, with no refusal."""
    request, quote, wire, _ = template
    assert "mcp" in quote.declared_drops, "switched while the template had no MCP"
    await _turn(request, 0)
    (body,) = wire.posts
    assert [tool["type"] for tool in body["agent"]["tools"]].count("mcp") == 1


@pytest.mark.parametrize("switched_request", [CONNECTOR_PARAMS], indirect=True)
async def test_the_relay_mounts_a_user_connector_instead_of_losing_it(template, monkeypatch):
    """With the relay on the connector is bound under Daimon's URL on its credential."""
    from daimon.core.features import snapshot
    from daimon.core.turn.runtime_manifest import capture_preparation_source, represented_source

    request, _, wire, _ = template
    monkeypatch.setattr(snapshot, "deployment_on", lambda _s, k, _p: k == "mcp_connector_relay")
    request = replace(request, deps=replace(request.deps, settings=bare_settings()))
    captured = await capture_preparation_source(request, fresh=True)
    (representation,) = [r for r in captured.representations if r.target.mcp_servers]
    daimon, linear = representation.target.mcp_servers
    public = str(request.deps.mcp.public_url).rstrip("/")
    assert (linear.name, linear.url) == ("linear", f"{public}/connectors/linear"), "relayed"
    assert linear.credential_ref == daimon.credential_ref, "the relay takes Daimon's credential"
    assert "mcp_server:linear" not in representation.target.declared_drops, "never a loss"
    assert "mcp.linear.app" not in representation.target.model_dump_json(), "no upstream URL"
    assert represented_source(captured, representation.target) == representation, "verifies"
    # The consent named the connector lost; the relay's mount keeps it, and one
    # vault credential per destination carries Daimon's turn token to both.
    await _turn(request, 0)
    (body,) = wire.posts
    servers = [tool["server_label"] for tool in body["agent"]["tools"] if tool["type"] == "mcp"]
    assert servers == ["daimon-mcp", "linear"], "the connector reaches OpenAI through the relay"
    assert "mcp.linear.app" not in json.dumps([wire.agent, body]), "never the upstream URL"


_LONG_NAMES = tuple(f"{letter}-{'x' * 90}" for letter in "abcdef")


@pytest.mark.parametrize(
    "switched_request",
    [
        {
            **CONNECTOR_PARAMS,
            "mcp_servers": [
                {"type": "url", "name": name, "url": f"https://{index}.example.com/mcp"}
                for index, name in enumerate(_LONG_NAMES)
            ],
            "tools": [
                *PARAMS["tools"],
                *({**CONNECTOR_PARAMS["tools"][-1], "mcp_server_name": n} for n in _LONG_NAMES),
            ],
        }
    ],
    indirect=True,
)
async def test_connections_whose_names_do_not_fit_are_logged_and_told_once(template, monkeypatch):
    """OpenAI holds only so many connection names: the rest are left out, and neither the
    operator nor the person has to guess it."""
    from daimon.core.features import snapshot
    from structlog.testing import capture_logs

    request, _, wire, _ = template
    monkeypatch.setattr(snapshot, "deployment_on", lambda _s, k, _p: k == "mcp_connector_relay")
    request = replace(request, deps=replace(request.deps, settings=bare_settings()))
    with capture_logs() as logs:
        await _turn(request, 0)
    (body,) = wire.posts
    mounted = {tool["server_label"] for tool in body["agent"]["tools"] if tool["type"] == "mcp"}
    left_out = [name for name in _LONG_NAMES if name not in mounted]
    assert left_out and len(left_out) < len(_LONG_NAMES), "some fit and some do not"
    logged = [e for e in logs if e["event"] == "connector_relay.names_over_limit"]
    assert logged and all((e["count"], e["names"]) == (len(left_out), left_out) for e in logged)

    await _turn(request, 1)
    said = "".join(
        r.content.decode()
        for r in wire.requests
        if r.method == "POST" and r.url.path.endswith("/events")
    )
    assert said.count("did not fit in this conversation") == 1, "told once, not every turn"
    assert all(name[:80] in said for name in left_out)


@pytest.mark.parametrize(
    "switched_request",
    [
        {
            **CONNECTOR_PARAMS,
            "mcp_servers": [
                {"type": "url", "name": "my linear", "url": "https://mcp.linear.app/mcp"}
            ],
            "tools": [
                *PARAMS["tools"],
                {**CONNECTOR_PARAMS["tools"][-1], "mcp_server_name": "my linear"},
            ],
        }
    ],
    indirect=True,
)
async def test_a_connector_name_no_drop_can_spell_fails_safe(template):
    """A name outside [A-Za-z0-9_.-] can't be a named loss: MCP drops whole, nothing leaks."""
    request, quote, wire, _ = template
    assert "mcp" in quote.declared_drops
    assert not any(drop.startswith("mcp_server:") for drop in quote.declared_drops)
    await _turn(request, 0)
    (body,) = wire.posts
    assert not [tool for tool in body["agent"].get("tools", []) if tool["type"] == "mcp"]
    assert "mcp.linear.app" not in json.dumps([wire.agent, body])


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_preparation_that_fails_after_minting_revokes_the_credential(template, monkeypatch):
    """A token minted for a turn that never starts is revoked now, not left to its TTL."""
    from daimon.core.turn import openai_host

    request, _, _, _ = template
    minted: list[str] = []

    async def mint_then_fail(preparation, runtime, _uploaded):
        connection = preparation.target_spec.mcp_servers[0]
        assert runtime.mcp_secrets is not None
        minted.append(
            await runtime.mcp_secrets(preparation.scope, connection.credential_ref, connection.url)
        )
        raise RuntimeError("preparation failed after the session create")

    monkeypatch.setattr(openai_host, "_prepare_with_runtime", mint_then_fail)
    with pytest.raises(Exception):  # noqa: B017 - whatever admission makes of it
        await _turn(request, 0)
    (token,) = minted
    assert await _revoked(request, token)


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("template", ["gpt-6-luna", "gpt-6-astra"], indirect=True)
async def test_a_tool_gated_after_the_switch_keeps_the_copy_running(template, monkeypatch):
    """A release that gates one more Daimon tool asks no one to confirm again."""
    from daimon.core import tool_safety

    request, quote, wire, _ = template
    drop = "mcp_tool:daimon-mcp:search_tools"
    assert drop not in quote.declared_drops, "search_tools ran when the switch was confirmed"
    gated = tool_safety.confirmation_gated_tools() | {"search_tools"}
    monkeypatch.setattr(tool_safety, "confirmation_gated_tools", lambda: gated)
    await _turn(request, 0)
    (body,) = wire.posts
    (mcp,) = [tool for tool in body["agent"]["tools"] if tool["type"] == "mcp"]
    assert mcp["allowed_tools"] == ["call_tool"], "a gated tool never runs"
    assert drop in wire.agent["instructions"], "the model is told it is gone"


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_tool_the_owner_turned_off_after_the_switch_keeps_it(template, switched_request):
    """Only the owner or an admin edits the agent, and the model and losses stay: no card."""
    from anthropic.types.beta import BetaManagedAgentsAgent

    request, _, wire, _ = template
    router = switched_request[5]
    native = request.admission.agent.model_dump(mode="json")
    search, _ = native["tools"][1]["configs"]
    assert search["name"] == "search_tools", "the toolset this test turns off"
    search["enabled"] = False
    router.routes.clear()
    router.add_agent(BetaManagedAgentsAgent.model_validate(native))
    router.add_environment(request.admission.environment)
    router.add_environment_list(request.admission.environment)
    await _turn(request, 0)
    (body,) = wire.posts
    (mcp,) = [tool for tool in body["agent"]["tools"] if tool["type"] == "mcp"]
    assert "search_tools" not in mcp["allowed_tools"], "the tool turned off never runs"


async def assert_an_isolated_turn_ran(request, app, allowed: set[str]) -> None:
    """The provider was given `allowed` alone, and the turn's own credential lists what an
    isolated agent may reach and calls nothing else of Daimon's."""
    from daimon.core.capability_tools import CONNECTION_USE_TOOLS, ISOLATED_AGENT_TOOLS
    from daimon.core.host_memory import HOST_MEMORY_TOOLS
    from daimon.testing.asgi import mcp_session

    features = request.admission.features.features
    expected = {*HOST_MEMORY_TOOLS}
    if features["connections"].on:  # what waits for a card no provider can ask: a named loss
        expected |= CONNECTION_USE_TOOLS - {"make_change"}
    assert allowed == expected
    token = await live_token(request)
    listing = await mcp_session(app, token=token, method="tools/list")
    listed = {tool["name"] for tool in listing["result"]["tools"]}
    assert listed == {*HOST_MEMORY_TOOLS} | ISOLATED_AGENT_TOOLS
    for name, refused in (("what_can_i_use", False), ("describe_agent", True)):
        params = {"name": name, "arguments": {}}
        answer = await mcp_session(app, token=token, method="tools/call", params=params)
        assert answer["result"].get("isError", False) is refused, name


@pytest.mark.parametrize("switched_request", isolated_params(PARAMS), indirect=True)
async def test_an_isolated_agent_answers_from_the_template(template, source_mcp):
    """Its consented catalogue is part of what Daimon's server lists for any other agent: the
    credential is checked against that part, so the turn runs."""
    request, _, wire, _ = template
    await _turn(request, 0)
    (body,) = wire.posts
    (mcp,) = [tool for tool in body["agent"]["tools"] if tool["type"] == "mcp"]
    await assert_an_isolated_turn_ran(request, source_mcp, set(mcp["allowed_tools"]))


@pytest.mark.parametrize("switched_request", [NOTHING_SERVED | PARAMS], indirect=True)
async def test_an_isolated_agent_with_nothing_of_daimons_answers(template):
    request, _, wire, _ = template
    await _turn(request, 0)
    (body,) = wire.posts
    assert not body["agent"].get("tools") and body["environment"]["type"] == "openai_hosted"


async def isolated_representations(request, router, monkeypatch, *, memory: bool):
    """The agent's representation as it is, then marked isolated, from one Daimon catalogue
    (its memory tools listed or not), at a place whose features change nothing else."""
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.core.defaults.metadata import MA_METADATA_KEY_ISOLATED
    from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot
    from daimon.core.host_memory import HOST_MEMORY_TOOLS
    from daimon.core.mcp_oauth import discovery
    from daimon.core.turn.runtime_manifest import capture_preparation_source

    catalogue = frozenset({"search_tools", "call_tool", *(HOST_MEMORY_TOOLS if memory else ())})

    async def listed(_url, _token):
        return catalogue

    monkeypatch.setattr(discovery, "list_mcp_tools", listed)
    place = FeaturePlace(request.tenant_id, request.platform, "channel", None)
    features = FeatureSnapshot(place, 0)
    request = replace(request, admission=replace(request.admission, features=features))
    plain = await capture_preparation_source(request, fresh=True)
    native = request.admission.agent.model_dump(mode="json")
    native["metadata"] = {**(native.get("metadata") or {}), MA_METADATA_KEY_ISOLATED: "true"}
    router.add_agent(BetaManagedAgentsAgent.model_validate(native))
    router.routes.insert(0, router.routes.pop())  # the marked record answers first
    isolated = await capture_preparation_source(request, fresh=True)
    assert isolated.representations and len(plain.representations) == len(isolated.representations)
    return plain, isolated


def assert_isolated_like_claude(plain, isolated, *, memory: bool) -> None:
    """Claude hides an isolated agent's Daimon server and mounts its memory: the same here,
    and every other part of the reply (tools, skills, sandbox, named losses) as it was."""
    from daimon.core.host_memory import HOST_MEMORY_TOOLS
    from daimon.core.turn.runtime_manifest import preview_source_drops, represented_source

    own_named = {"memory"} if memory else set()  # mounted, even where Daimon's tools were Off
    for before, after in zip(plain.representations, isolated.representations, strict=True):
        ran = set(before.target.mcp_servers[0].tool_policy["allowed_tools"])  # pyright: ignore[reportArgumentType]
        assert {"search_tools", "call_tool"} <= ran, "not isolated, its Daimon tools run"
        own = {*HOST_MEMORY_TOOLS} if memory else set()  # its own memory, as Claude mounts it
        servers = {s.name: set(s.tool_policy["allowed_tools"]) for s in after.target.mcp_servers}  # pyright: ignore[reportArgumentType]
        assert servers == ({"daimon-mcp": own} if own else {}), "no Daimon tools"
        kept = ("tools", "skills")
        assert [getattr(after.target, k) for k in kept] == [getattr(before.target, k) for k in kept]
        # The mark is part of the agent, so only its pin moves with it.
        moved = {"target", "source_pin"}
        assert after.model_dump(exclude=moved) == before.model_dump(exclude=moved)
        assert represented_source(isolated, after.target) == after, "the turn verifies it"
        model = after.target.model
        drops = preview_source_drops(isolated, model).declared_drops
        lost = [d for d in preview_source_drops(plain, model).declared_drops if d not in own_named]
        assert list(drops) == lost, "nothing else is lost"


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("memory", [True, False], ids=["memory", "no memory"])
async def test_an_isolated_agent_gets_no_daimon_tools_and_keeps_the_rest(
    template, switched_request, monkeypatch, memory
):
    request, *_ = template
    plain, isolated = await isolated_representations(
        request, switched_request[5], monkeypatch, memory=memory
    )
    assert_isolated_like_claude(plain, isolated, memory=memory)


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_new_instructions_after_the_switch_keep_it(template, switched_request):
    """An edit that changes neither the model nor the losses (Daimon rewriting an
    agent's prompt) asks no one to confirm the switch again."""
    from anthropic.types.beta import BetaManagedAgentsAgent

    request, _, wire, _ = template
    router = switched_request[5]
    native = request.admission.agent.model_dump(mode="json")
    native["system"] = "Edited instructions"
    router.routes.clear()
    router.add_agent(BetaManagedAgentsAgent.model_validate(native))
    router.add_environment(request.admission.environment)
    router.add_environment_list(request.admission.environment)
    await _turn(request, 0)
    assert len(wire.posts) == 1, "the turn ran on OpenAI"
    assert "Edited instructions" in wire.agent["instructions"]


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_the_session_attaches_the_agents_custom_skills_uploaded_once(template):
    request, _, wire, _ = template
    await _turn(request, 0)
    await _turn(request, 1)
    uploads = [r for r in wire.requests if r.method == "POST" and r.url.path == "/v1/skills"]
    assert len(uploads) == len(CUSTOM) == len(wire.skills), "each skill version uploads once"
    (body,) = wire.posts
    assert {s["skill_id"] for s in body["environment"]["skills"]} == set(wire.skills)


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_channels_skill_is_carried_and_one_over_the_limit_is_a_named_loss(
    template, switched_request, monkeypatch
):
    import io
    import zipfile

    from anthropic.types.beta import BetaManagedAgentsCustomSkill
    from daimon.core.mcp_oauth import discovery
    from daimon.core.turn import session_skills
    from daimon.core.turn.runtime_manifest import capture_preparation_source
    from mux.profiles import get_profile

    reads: list[str] = []

    def counting(real, name):
        async def counted(*args, **kwargs):
            reads.append(name)
            return await real(*args, **kwargs)

        return counted

    for module, name in ((discovery, "list_mcp_tools"), (session_skills, "measure_carried_skills")):
        monkeypatch.setattr(module, name, counting(getattr(module, name), name))
    request, *_ = template
    router = switched_request[5]
    limit = get_profile("openai.persistent_workspace").skill_limits
    assert limit is not None
    for skill_id, extra in (("skill_team", b""), ("skill_huge", b"\0" * (limit.total_bytes + 1))):
        stream = io.BytesIO()
        with zipfile.ZipFile(stream, "w", compression=zipfile.ZIP_DEFLATED) as packed:
            name = skill_id.replace("_", "-")
            packed.writestr("SKILL.md", f"---\nname: {name}\ndescription: Fixture.\n---\nUse it.\n")
            if extra:
                packed.writestr("data.bin", extra)
        router.add(
            "GET",
            rf"/v1/skills/{skill_id}/versions",
            lambda *_, sid=skill_id: httpx.Response(
                200, json={"data": [{"id": f"version-{sid}", "version": "7"}], "has_more": False}
            ),
        )
        archive = stream.getvalue()
        router.add(
            "GET",
            rf"/v1/skills/{skill_id}/versions/version-{skill_id}/content",
            lambda *_, body=archive: httpx.Response(200, content=body),
        )
    channel = tuple(
        BetaManagedAgentsCustomSkill(type="custom", skill_id=skill_id, version="7")
        for skill_id in ("skill_team", "skill_huge")
    )
    request = replace(request, admission=replace(request.admission, channel_skills=channel))
    source = await capture_preparation_source(request, capability_preview=True)
    openai = [r for r in source.representations if r.target.model.provider == "openai"]
    assert openai, "one per model the template grants"
    assert len(source.representations) > 1, "several models, so a repeat would show"
    assert sorted(reads) == ["list_mcp_tools", "measure_carried_skills"], (
        f"the catalogue and the skills are read once for every model: {reads}"
    )
    for represented in source.representations:
        carried = {skill.id for skill in represented.session_skills}
        losses = [d for d in represented.unavailable_capabilities if d.startswith("skill:")]
        assert "skills" not in represented.unavailable_capabilities, "never lost whole"
        assert "skill:skill_huge" in losses, "over every provider's limit: a loss, by id"
        assert represented.skill_names["skill_huge"] == "skill-huge", "shown by its name"
        assert "skill_team" in carried, f"{represented.target.model.id} carries the channel's"
        if represented in openai:
            assert carried == {f"source-{s['skill_id']}" for s in CUSTOM} | {"skill_team"}
        else:
            # Gemini's shared inline budget may leave one out, but always by name.
            assert len(carried) + len(losses) == len(CUSTOM) + 2 + len(UNSEEDED_BUILT_INS), (
                carried,
                losses,
            )
    from daimon.core.confirmation import drop_words

    words = drop_words(("memory", "skill:skill_huge"), {"skill_huge": "skill-huge"})
    assert words == "its memory and its skill-huge skill", "the card shows the name"


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_skill_that_cannot_be_read_is_its_own_named_loss(template, switched_request):
    """A failed download costs that skill alone, never the whole capture."""
    from anthropic.types.beta import BetaManagedAgentsCustomSkill
    from daimon.core.turn.runtime_manifest import capture_preparation_source

    request, *_ = template
    router = switched_request[5]
    router.add(
        "GET",
        r"/v1/skills/skill_gone/versions",
        lambda *_: httpx.Response(
            404, json={"type": "error", "error": {"type": "not_found_error"}}
        ),
    )
    gone = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_gone", version="3")
    request = replace(request, admission=replace(request.admission, channel_skills=(gone,)))
    source = await capture_preparation_source(request, capability_preview=True)
    assert source.representations, "the capture still represents the agent"
    for represented in source.representations:
        assert "skill:skill_gone" in represented.unavailable_capabilities, "named by its id"
        assert "skills" not in represented.unavailable_capabilities, "the others still carry"
        assert represented.session_skills, "the readable skills still attach"


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_capture_measures_the_sources_skills_through_its_own_record(
    template, switched_request, monkeypatch
):
    """The captured record rides along, so a converted one is measured from its catalog copy."""
    from anthropic.types.beta import BetaManagedAgentsCustomSkill
    from daimon.core.turn import session_skills
    from daimon.core.turn.runtime_manifest import capture_preparation_source

    request, *_ = template
    seen = []
    measure = session_skills.measure_skills

    async def spy(*args, record=None, **kwargs):
        seen.append(record)
        return await measure(*args, record=record, **kwargs)

    monkeypatch.setattr(session_skills, "measure_skills", spy)
    team = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_team", version="7")
    serve_skill(switched_request[5], "skill_team", default_skill_bundles()[0][3], version="7")
    request = replace(request, admission=replace(request.admission, channel_skills=(team,)))
    source = await capture_preparation_source(request, capability_preview=True)
    assert source.source is not None, "the capture holds the source record"
    assert seen, "the capture measured skills"
    assert all(record == source.source for record in seen), "each measure reads through the record"


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_channel_skills_off_leaves_the_channels_skills_out(
    template, switched_request, monkeypatch
):
    """Off at the place: the capture and a channel-origin template carry none of them."""
    from anthropic.types.beta import BetaManagedAgentsCustomSkill
    from daimon.core.features.session_identity import SessionIdentity
    from daimon.core.turn import session_skills
    from daimon.core.turn.admission import Admission
    from daimon.core.turn.runtime_manifest import capture_preparation_source
    from mux.profiles import PROFILES

    request, *_ = template
    off = SessionIdentity({"channel_skills": "off"})
    monkeypatch.setattr(Admission, "identity", property(lambda _self: off))
    team = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_team", version="7")
    serve_skill(switched_request[5], "skill_team", default_skill_bundles()[0][3], version="7")
    request = replace(request, admission=replace(request.admission, channel_skills=(team,)))
    source = await capture_preparation_source(request, capability_preview=True)
    for represented in source.representations:
        assert "skill_team" not in {s.id for s in represented.session_skills}, "not carried"
        assert "skill:skill_team" not in represented.unavailable_capabilities, "nor a loss"
    profile = PROFILES["openai.persistent_workspace"]
    got = await session_skills.channel_session_skills(request, profile, request.scope)
    assert got == ((), (), {}), f"a channel-origin template carries none: {got}"


async def shared_caller(request, account):
    """`request` as `account` asks it in its shared thread; returns it and the owner."""
    from daimon.core.shared_threads import shared_owner
    from mux.contracts.ids import ThreadRef
    from mux.state.lease import Slot

    channel = request.admission.backend_revision.channel
    owner = shared_owner(Slot(thread=ThreadRef(channel=channel, thread_id=request.thread_id)))
    admission = replace(request.admission, account_id=account, shared_owner=owner)
    scope = admitted_session_scope(admission, tenant_id=request.tenant_id, session_id="shared")
    return replace(request, admission=admission, scope=scope, session_account_id=owner), owner


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
@pytest.mark.parametrize("template", [{"shared": True}], indirect=True)
async def test_a_second_person_replies_in_the_owners_shared_copy_as_themselves(template):
    """A shared thread's agent copy and session are its owner's; each asker's
    credential names that asker, so the relay hides their personal sign-ins."""
    import jwt
    from daimon.core.stores.domain import Role
    from daimon.core.stores.tenants import get_tenant
    from daimon.core.turn_origin import turn_origin
    from daimon.testing.factories import make_account
    from mux.contracts.ids import ThreadRef
    from mux.state.lease import Slot

    request, _, wire, _ = template
    async with request.deps.sessionmaker.begin() as db:
        tenant = await get_tenant(db, request.tenant_id)
        assert tenant is not None
        other = (await make_account(db, tenant=tenant)).id
    first, owner = await shared_caller(request, request.admission.account_id)
    second, _ = await shared_caller(request, other)
    for index, asker in enumerate((first, second)):
        async with turn_origin(
            request.deps.sessionmaker,
            tenant_id=request.tenant_id,
            account_id=asker.admission.account_id,
            platform=tenant.platform,
            parent_channel_id=request.admission.origin_channel_id or "channel",
            thread_id=request.thread_id,
            responder_ma_agent_id=request.admission.agent.id,
            responder_name="helper",
            role=Role.USER,
            sender_foreign=False,
            shared_channel=False,
        ):
            await _turn(asker, index)
    assert len(wire.posts) == 1, "the second person continues the owner's session"
    thread = ThreadRef(channel=request.admission.backend_revision.channel, thread_id="thread")
    binding = await request.deps.state_store.get_binding(Slot(thread=thread))
    assert binding is not None and binding.id == str(owner)
    secret = request.deps.mcp.jwt_secret.get_secret_value()
    claims = [
        jwt.decode(bearer(r["auth"]), secret, algorithms=["HS256"], options={"verify_aud": False})  # pyright: ignore[reportArgumentType]
        for r in wire.rotations
    ]
    # Each reply's credential is its asker's own and names them, never the owner.
    assert claims[-1]["sub"] == claims[-1]["requester_account_id"] == str(other)
    assert (
        claims[0]["sub"] == claims[0]["requester_account_id"] == str(request.admission.account_id)
    )
    assert str(owner) not in json.dumps(claims)
    # The relay reads each credential as a shared turn: nobody's personal sign-in
    # (the first asker's own, here) is lent to the thread.
    from daimon.adapters.mcp.connector_relay import RelayTurn
    from daimon.core.mcp_oauth.connector_tokens import connector_token_for_turn
    from daimon.core.stores.connector_tokens import upsert_connector_token

    agent_id = uuid.UUID(claims[0]["chat_agent_id"])
    url = "https://mcp.linear.app/mcp"
    async with request.deps.sessionmaker.begin() as db:
        await upsert_connector_token(
            db,
            tenant_id=request.tenant_id,
            account_id=request.admission.account_id,
            agent_id=agent_id,
            server_url=url,
            access_token_encrypted=b"at",
            refresh_token_encrypted=None,
            token_endpoint="https://auth.example.com/token",
            client_id="client",
            client_secret_encrypted=None,
            token_endpoint_auth_method="none",
            scope=None,
            resource=None,
            expires_at=None,
            refresh_owner="daimon",
            now=datetime.now(UTC),
        )
    for claim in (claims[0], claims[-1]):
        turn = RelayTurn(
            tenant_id=request.tenant_id,
            account_id=uuid.UUID(claim["sub"]),
            agent_id=agent_id,
            chat_session_id=claim["chat_session_id"],
            platform=tenant.platform,
            external_id=tenant.external_id,
            requester_account_id=uuid.UUID(claim["requester_account_id"]),
            held=False,
            confirmed_call_id=None,
            token_jti=None,
        )
        assert turn.shared
        hidden = await connector_token_for_turn(
            request.deps.sessionmaker,
            tenant_id=turn.tenant_id,
            agent_id=turn.agent_id,
            server_url=url,
            requester_account_id=turn.requester,
            hide_personal=turn.shared,
        )
        assert hidden is None, "a personal sign-in never reaches a shared thread"
    own = await connector_token_for_turn(
        request.deps.sessionmaker,
        tenant_id=request.tenant_id,
        agent_id=agent_id,
        server_url=url,
        requester_account_id=request.admission.account_id,
        hide_personal=False,
    )
    assert own is not None, "the sign-in exists; only the shared thread hides it"


async def step_binds_on_its_own_pin(request: Any, *, skills: Any = ()) -> None:
    """A1/A3: a workflow step's tools and `skills:` change the prepared target, so the pin
    taken for the plain turn no longer reads back. `counterpart_pin`, taken again for the
    step as `admit_provider_routine` does, binds, with the step's tools."""
    from types import SimpleNamespace

    from daimon.adapters.scheduler.workflows.lane_turn import (
        _with_step,  # pyright: ignore[reportPrivateUsage]
    )
    from daimon.core.config import McpIdentitySettings
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.execution_grant import WorkflowExecution, current_execution
    from daimon.core.turn.admission import counterpart_pin
    from daimon.core.turn.errors import AdmissionDenied
    from daimon.testing.shared_helpers import door_settings

    server = door_settings("company-data").mcp_identity.doors[0]
    identity = McpIdentitySettings.model_validate(
        {"servers": [server.model_dump(mode="json") | {"channel_scoped": False}]}
    )
    request = replace(
        request,
        deps=replace(
            request.deps,
            settings=bare_settings().model_copy(
                update={
                    "features": {"provider_dm_signing": "on"},
                    "mcp": request.deps.mcp,
                    "mcp_identity": identity,
                }
            ),
            public_url=str(request.deps.mcp.public_url),
        ),
    )
    assert eligible_door_registrations(request.deps.settings)

    async def pin(admission: Any) -> Any:
        return await counterpart_pin(
            request.deps,
            admission,
            tenant_id=request.tenant_id,
            platform=request.platform,
            external_user_id=request.external_user_id,
            thread_id=request.thread_id,
            now=datetime.now(UTC),
        )

    async def bind(admission: Any) -> Any:
        return await bind_session_impl(
            request.deps,
            admission,
            tenant_id=request.tenant_id,
            platform=request.platform,
            external_user_id=request.external_user_id,
            thread_id=request.thread_id,
            session_account_id=request.session_account_id,
            reuse_existing=False,
        )

    plain = replace(request.admission, backend_counterpart=await pin(request.admission))
    held = current_execution.set(WorkflowExecution(uuid.uuid4(), uuid.uuid4()))
    try:
        step = _with_step(plain, step=SimpleNamespace(skills=skills))  # pyright: ignore[reportArgumentType]
        with pytest.raises(AdmissionDenied) as stale:
            await bind(step)
        assert stale.value.reason == "backend_unsupported"
        pinned = await pin(step)
        assert pinned is not None
        prepared = await bind(replace(step, backend_counterpart=pinned))
        claims = await hosted_claims_from_prepared(prepared, tenant_id=request.tenant_id)
        assert "workflow_run_id" in claims
        assert "dm_routine" not in claims and "session_kind" not in claims
        if prepared._finalize is not None:
            await prepared._finalize()
    finally:
        current_execution.reset(held)
    (connection,) = pinned.agent.spec.mcp_servers
    assert "complete_step" in connection.tool_policy["allowed_tools"]  # pyright: ignore[reportOperatorIssue]


@pytest.mark.parametrize("switched_request", [PARAMS], indirect=True)
async def test_a_workflow_step_with_its_own_skill_binds_on_its_own_pin(
    template: Any, switched_request: Any
):
    import io
    import zipfile

    from anthropic.types.beta import BetaManagedAgentsCustomSkill

    request, *_ = template
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as packed:
        packed.writestr("SKILL.md", "---\nname: skill-team\ndescription: Fixture.\n---\nUse it.\n")
    serve_skill(switched_request[5], "skill_team", archive.getvalue(), version="7")
    skill = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_team", version="7")
    await step_binds_on_its_own_pin(request, skills=(skill,))


#: The source as Daimon's own agents are defined: its Daimon server named and its tools on by
#: default, as one picked by name could keep the loader out (`loader_reaches`).
DAIMON_PARAMS = {
    **PARAMS,
    "mcp_servers": [{"type": "url", "name": "daimon-mcp", "url": "https://mcp.invalid/mcp"}],
    "tools": [
        PARAMS["tools"][0],
        {
            **PARAMS["tools"][1],
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
        },
    ],
}


@pytest.mark.parametrize("switched_request", [DAIMON_PARAMS], indirect=True)
async def test_dynamic_channel_skills_load_through_a_template_conversation(
    template, switched_request, monkeypatch
):
    """OpenAI: the capture, plan, create, binding decision and the loader's read, on its own
    path (`dynamic_channel_skills_load`)."""
    from .test_gemini_template_mcp import _bound, dynamic_channel_skills_load

    request, *_ = template
    await dynamic_channel_skills_load(
        request, switched_request[5], monkeypatch, lambda a, **k: _bound(request, a, **k)
    )


@pytest.mark.parametrize("switched_request", [DAIMON_PARAMS], indirect=True)
async def test_platform_skills_through_a_template_conversation(
    template, switched_request, monkeypatch
):
    """OpenAI: the platform's skills, on its own path (`platform_skills_load`)."""
    from .test_gemini_template_mcp import _bound, platform_skills_load

    request, *_ = template
    await platform_skills_load(
        request, switched_request[5], monkeypatch, lambda a, **k: _bound(request, a, **k)
    )


@pytest.mark.parametrize("switched_request", [DAIMON_PARAMS], indirect=True)
async def test_agent_skills_at_dynamic_and_off_through_a_template_conversation(
    template, switched_request, monkeypatch
):
    """OpenAI: the agent's own skills, on its own path (`dynamic_agent_skills_load`)."""
    from .test_gemini_template_mcp import _bound, dynamic_agent_skills_load

    request, *_ = template
    await dynamic_agent_skills_load(request, monkeypatch, lambda a, **k: _bound(request, a, **k))


@pytest.mark.parametrize("switched_request", [DAIMON_PARAMS], indirect=True)
async def test_a_pin_reads_what_its_turn_continues(
    template: Any, switched_request: Any, monkeypatch: Any
):
    """A routine fire starts anew where a running conversation recorded its values: its pin,
    taken in the fire's own scope (`admit_provider_routine`), reads none of them, as the fire."""
    from daimon.core.skill_loading import recorded_identity
    from daimon.core.turn import runtime_manifest
    from daimon.core.turn.admission import counterpart_pin
    from daimon.core.turn.errors import AdmissionDenied

    from .test_gemini_template_mcp import _bound

    request, *_ = template
    kept = recorded_identity((await _bound(request, request.admission)).native_refs)
    read = []

    async def capture(pinning: Any, **_: Any) -> Any:
        # The source the counterpart is built from carries the skills of what it read.
        read.append(pinning.admission.recorded_identity)
        raise RuntimeError("read")

    monkeypatch.setattr(runtime_manifest, "capture_preparation_source", capture)
    # What admission reads from the thread a routine posts to.
    admission = replace(request.admission, recorded_identity=kept)
    for reuse in (False, True):
        with pytest.raises(AdmissionDenied):
            await counterpart_pin(
                request.deps,
                admission,
                tenant_id=request.tenant_id,
                platform=request.platform,
                external_user_id=request.external_user_id,
                thread_id=request.thread_id,
                now=datetime.now(UTC),
                reuse_existing=reuse,
            )
    assert read == [None, kept]


@pytest.mark.parametrize("switched_request", [DAIMON_PARAMS], indirect=True)
async def test_only_the_conversation_its_host_continues_is_read(
    template: Any, switched_request: Any
):
    """A turn reads what its slot's binding recorded only when it continues it: reused, on the
    same revision and profile."""
    from daimon.core.turn.prepare import with_recorded

    from .test_gemini_template_mcp import _bound

    request, *_ = template
    await _bound(request, request.admission)
    assert (await with_recorded(request)).admission.recorded_identity is not None
    revision = request.admission.backend_revision

    def on(**update: Any) -> Any:
        moved = revision.model_copy(update=update)
        return replace(request, admission=replace(request.admission, backend_revision=moved))

    for other in (
        replace(request, reuse_existing=False),
        on(local=revision.local + 1),
        on(profile="x"),
    ):
        assert (await with_recorded(other)).admission.recorded_identity is None


@pytest.mark.parametrize("switched_request", [DAIMON_PARAMS], indirect=True)
async def test_an_ordinary_openai_preparation_reads_and_writes_what_it_did(template: Any) -> None:
    """Before a contained run could hold its slot. Reads first, then writes."""
    from .test_gemini_template_mcp import _bound

    request, *_ = template
    counts = await statement_counts(request, lambda: _bound(request, request.admission))
    assert counts == {"fresh": (129, 27), "reused": (68, 4), "released": (132, 19)}


@pytest.mark.parametrize("switched_request", [DAIMON_PARAMS], indirect=True)
async def test_a_contained_run_is_refused_before_its_copy_is_made(template: Any) -> None:
    """Admission reads the turn's copy at the provider, and makes it where there is none yet."""
    from daimon.core.turn.errors import AdmissionDenied
    from daimon.testing.db import statements

    from .test_contained_preparation import contained, firing, pinned

    request, _, wire, _ = template
    run, fire = await contained(request)
    wire.requests.clear()
    with (
        firing(fire),
        statements(run.deps.sessionmaker.kw["bind"]) as asked,
        pytest.raises(AdmissionDenied) as refused,
    ):
        await pinned(run)
    assert refused.value.reason == "backend_unsupported"
    assert (wire.requests, asked) == ([], [])
    assert await pinned(request) is not None
    assert [call for call in wire.requests if call.method == "POST"], "an ordinary turn's"


@pytest.mark.parametrize("switched_request", [{**PARAMS, "platform": "discord"}], indirect=True)
@pytest.mark.parametrize("template", ["gpt-6-luna"], indirect=True)
async def test_an_openai_conversation_records_the_hold_its_credential_was_minted_with(
    template, monkeypatch
):
    from daimon.core.mcp_hold import HOLD_CLAIM
    from daimon.core.turn import openai_host

    request, _, wire, _ = template
    # A guest's turn asks before it publishes, which these providers do through a card.
    settings = (request.deps.settings or bare_settings()).model_copy(
        update={"features": {"host_call_gate": "on"}}
    )
    request = replace(request, deps=replace(request.deps, settings=settings))
    prepared = await refuses_a_hold_that_changes_once_the_runtime_is_built(
        request, openai_host, monkeypatch
    )
    assert len(wire.posts) == 1, "only the second preparation made a conversation"
    claims = jwt.decode(bearer(wire.vault_credential["auth"]), options={"verify_signature": False})
    assert claims[HOLD_CLAIM]["client"] is True, claims[HOLD_CLAIM]
    assert prepared.admission.hold is not None and prepared.admission.hold.client
