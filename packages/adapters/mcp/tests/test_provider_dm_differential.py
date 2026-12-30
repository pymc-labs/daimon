"""Compare a provider DM fire's signed connector, data door, and connection."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import asyncio
import datetime as dt
import json
import uuid
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any, Final, Literal, cast

import httpx
import jwt as pyjwt
import pytest
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.connector_relay import (
    CONNECTOR_ROUTE,
    _run_credential,
    build_connector_relay,
    relay_turn,
)
from daimon.adapters.mcp.identity_relay import (
    RELAY_METHODS,
    RELAY_ROUTE,
    SignedServers,
    build_identity_relay_route,
)
from daimon.adapters.mcp.middleware.host_call_gate import HostCallGate
from daimon.adapters.mcp.middleware.mcp_identity import (
    IdentityMiddleware,
    production_agent_id_resolver,
    production_internal_resolver,
    production_is_admin_resolver,
    production_role_resolver,
    production_subject_resolver,
    production_tenant_resolver,
)
from daimon.adapters.mcp.provider_signing import SignedRefused
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tools.agent_memory import register_agent_memory_tools
from daimon.adapters.mcp.tools.connection_use import register_connection_use_tools
from daimon.core.caller_proof import (
    REFUSE_NO_ELIGIBLE_SPACE,
    REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE,
    REFUSE_UNVERIFIED_PRIVATE_CHAT,
    REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
)
from daimon.core.channel_backend import set_channel_backend
from daimon.core.company_data_calls import CallLog
from daimon.core.config import (
    DoorServer,
    McpIdentitySettings,
    Settings,
    SignedIdentityServer,
)
from daimon.core.connections import review
from daimon.core.connections.agent_use import NOT_IN_A_RUN, UNKNOWN
from daimon.core.github_credentials import encrypt_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    NO_CONFIRMATION_LABEL,
    OPENAI_TEMPLATE_MCP_LABEL,
    SESSION_KIND_CLAIM,
    SessionCredential,
    bind_execution_session,
    mint_agent_mcp_token,
)
from daimon.core.mcp_identity import (
    DmRoutineRelay,
    IdentitySigner,
    encode_seed,
    generate_signing_key,
    relay_url,
)
from daimon.core.provider_routine import routine_scope_thread
from daimon.core.routine_approval import revision_now
from daimon.core.scope import DeploymentDefault
from daimon.core.session_seal import SEAL_CLAIM
from daimon.core.stores import connections as connection_store
from daimon.core.stores import connector_tokens as connector_token_store
from daimon.core.stores import mux_state
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.routines import get_routine
from daimon.core.stores.security_audit import list_events
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.turn_origin import execution_origin
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.crypto import make_fernet
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent
from daimon.testing.mcp_server import MCPTestServer
from fastmcp import FastMCP
from mux.contracts.config import BackendConfig
from mux.contracts.ids import ChannelRef, ModelRef, Scope, ThreadRef
from mux.contracts.resources import AgentSpec, ProviderBinding
from mux.profiles.openai import PERSISTENT_WORKSPACE
from mux.state.lease import Slot
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from pydantic import JsonValue, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Route
from structlog.testing import capture_logs

from packages.core.tests import test_signed_evidence
from packages.core.tests.conftest import origin_clock as origin_clock
from packages.core.tests.test_door_decision import SECRET as DOOR_SECRET
from packages.core.tests.test_door_decision import read_setup as read_setup
from packages.core.tests.test_door_room_parity import _hosted_credential
from packages.core.tests.test_door_routine import (
    _with_own_google,  # pyright: ignore[reportUnknownVariableType]
)
from packages.core.tests.test_signed_evidence import AGENT, ASKER
from packages.core.tests.test_signed_evidence import certified_room as certified_room
from packages.core.tests.test_signed_evidence import sessions as sessions

from .hub.test_connections import Server
from .test_door_relay import _json_reply  # pyright: ignore[reportUnknownVariableType]
from .test_door_relay import signed_call as signed_call
from .test_door_relay import wire as wire
from .test_door_sender import LISTING, PATH, RESULT, Both, _reply
from .test_door_sender import both as both
from .test_identity_relay import OWNER, QUICK, SECRET, _Person
from .test_identity_relay import _routine as _make_routine
from .test_identity_relay import _routine as _relay_routine
from .test_identity_relay_room import CONTAINED, _facts
from .test_identity_relay_wake import _continuation
from .test_personal_decision import evidence_time as evidence_time
from .test_provider_signing_dm_routine import Fire, _fire
from .test_signed_servers_parity import KEY, PUBLIC, STATIC_KEY, Case, _settings
from .tools.test_connection_use import (
    READ,
    Scene,
    _routine,
    _routine_run,
)
from .tools.test_connection_use import _settings as _connection_settings
from .tools.test_connection_use import scene as scene

Sessions = async_sessionmaker[AsyncSession]
type WireCall = tuple[dict[str, object], Any, Any]


@asynccontextmanager
async def _audited_tool_app(
    name: str,
    runtime: McpRuntime,
    settings: Settings,
    sessions: Sessions,
    secret: bytes,
    register: Callable[[FastMCP, McpRuntime], None],
) -> AsyncIterator[Starlette]:
    """Give every bare MCP app the audit shutdown that the production lifespan gives it."""
    mcp = MCPTestServer(
        name,
        auth=DaimonJWTVerifier(secret=secret, sessionmaker=sessions, settings=settings),
    )
    edge = IdentityMiddleware(
        subject_resolver=production_subject_resolver,
        tenant_resolver=production_tenant_resolver,
        role_resolver=production_role_resolver,
        agent_id_resolver=production_agent_id_resolver,
        is_admin_resolver=production_is_admin_resolver,
        internal_resolver=production_internal_resolver,
        sessionmaker=sessions,
        settings=settings,
    )
    edge.attach_host_call_gate(HostCallGate(runtime, public_url="https://mcp.example.com/mcp"))
    mcp.add_middleware(edge)
    register(mcp, runtime)
    async with mcp.server_lifetime():
        yield mcp.http_app(path="/mcp", stateless_http=True)


# Door-dispatch differences observed with (no DM facts, DM facts). Connection
# discovery follows its separate place rule when the feature is On.
DOOR_ADMISSION_DIFFERENCES: Final[dict[tuple[str, str], tuple[bool, bool]]] = {
    ("owner_fire", "connection"): (False, True),
    ("person_dm", "address"): (True, False),
    ("person_team_room", "address"): (True, False),
    ("room_job_thread", "connection"): (True, False),
}


async def _authenticated_connection_call(scene: Scene, settings: Settings, token: str) -> str:
    """Use the MCP bearer edge, identity middleware, and connection handler."""
    runtime = scene.turns.runtime
    async with _audited_tool_app(
        "connection proof",
        runtime,
        settings,
        scene.sessions,
        b"s" * 32,
        register_connection_use_tools,
    ) as app:
        answer = await call_mcp_tool(app, token=token, name="use_tool", arguments=READ)
    result = answer["result"]
    assert isinstance(result, dict)
    content = cast("list[dict[str, object]]", result["content"])
    return "".join(str(part.get("text", "")) for part in content)


async def _mint(fire: Fire, *, facts: bool) -> str:
    settings = _settings()
    settings.features["provider_dm_signing"] = "on"
    relay_facts = fire.claims["dm_routine"]
    assert isinstance(relay_facts, dict)
    values = cast("Mapping[str, object]", relay_facts)
    owner = values["owner"]
    channel = values["channel"]
    revision = values["revision"]
    assert isinstance(owner, str) and isinstance(channel, str) and isinstance(revision, str)
    relay = DmRoutineRelay(
        fire.routine_id,
        owner,
        fire.turn.execution_id,
        revision,
        channel,
    )
    now = dt.datetime.now(dt.UTC)
    assert fire.turn.execution_id is not None
    async with fire.sessions.begin() as db:
        token = await mint_agent_mcp_token(
            db,
            account_id=fire.person.account_id,
            tenant_id=fire.person.tenant_id,
            agent_id=fire.person.agent_id,
            label=NO_CONFIRMATION_LABEL,
            secret=SECRET,
            now=now,
            ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True,
            surface="provider_turn",
            template_turn=True,
            routine_fire=(fire.routine_id, fire.turn.execution_id),
            settings=settings,
            dm_routine_relay=relay if facts else None,
            dm_owner=owner,
            private_kind=facts,
        )
    with execution_origin(fire.origin.id):
        return await bind_execution_session(
            fire.sessions,
            token=token,
            secret=SECRET,
            scope=Scope(
                tenant_id=str(fire.person.tenant_id),
                account_id=str(fire.person.account_id),
                principal_id="owner",
                authorization_id="fire",
            ),
            agent_id=fire.person.agent_id,
            now=now,
        )


async def _production_case(
    fire: Fire,
    *,
    server: SignedIdentityServer | None = None,
    unsigned: bool = False,
    provider: Literal["claude", "gemini"] = "gemini",
    permissions: Mapping[str, str] | None = None,
) -> Case:
    """Use the saved agent and real connector/key loaders; replace outside transports only."""
    settings = _settings()
    settings.features["provider_dm_signing"] = "on"
    chosen = server or fire.server
    if chosen.auth == "bearer":
        chosen = SignedIdentityServer.model_validate(
            chosen.model_dump(mode="json", exclude={"issuer", "audience"})
            | {
                "workspaces": ["discord:guild-1"],
                "agents": list(chosen.agents),
            }
        )
    case = Case(fire.sessions, provider, fire.person, server=chosen, settings=settings)
    case.connector_permissions = cast(
        "Mapping[str, Any]", permissions or {"read": "auto", "write": "ask"}
    )
    if unsigned:
        case.connector_url = "https://records.example.com/mcp"
    settings.mcp_identity = McpIdentitySettings(
        signing_key=SecretStr(encode_seed(case.key)),
        servers=[chosen],
        bearers={chosen.name: SecretStr(STATIC_KEY)} if chosen.auth == "bearer" else {},
    )
    case.auth = DaimonJWTVerifier(secret=SECRET, sessionmaker=fire.sessions, settings=settings)
    case.signed = SignedServers(
        servers={chosen.name: chosen},
        sessionmaker=fire.sessions,
        tokens=IdentitySigner(case.key, door_names=frozenset()),
        clients={
            chosen.name: httpx.AsyncClient(transport=httpx.MockTransport(case.upstream.handle))
        },
        clock=lambda: dt.datetime.now(dt.UTC),
        public_url=PUBLIC,
        turn_wait=QUICK,
        bearers=settings.mcp_identity.bearers,
    )
    url = case.connector_url or relay_url(PUBLIC, chosen.name)
    agent = ma_agent(
        id=fire.origin.responder_ma_agent_id,
        name=fire.origin.responder_name,
        tenant_id=fire.person.tenant_id,
        mcp_servers=[{"type": "url", "name": KEY, "url": url}],
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": KEY,
                "default_config": {"enabled": False, "permission_policy": {"type": "always_ask"}},
                "configs": [
                    {
                        "name": name,
                        "enabled": permission != "disabled",
                        "permission_policy": {
                            "type": "always_allow" if permission == "auto" else "always_ask"
                        },
                    }
                    for name, permission in case.connector_permissions.items()
                ],
            }
        ],
    )
    router = MARouter()
    router.add_agent_list(agent)
    router.add_agent(agent)
    client = build_fake_anthropic(router.dispatch)
    fernet = make_fernet()
    if unsigned:
        now = dt.datetime.now(dt.UTC)
        async with fire.sessions.begin() as db:
            await connector_token_store.upsert_connector_token(
                db,
                tenant_id=fire.person.tenant_id,
                account_id=None,
                agent_id=fire.person.agent_id,
                server_url=url,
                access_token_encrypted=encrypt_token(fernet, "connector-key"),
                refresh_token_encrypted=encrypt_token(fernet, "refresh-key"),
                token_endpoint="https://auth.example.com/token",
                client_id="cid",
                client_secret_encrypted=None,
                token_endpoint_auth_method="none",
                scope="read",
                resource=url,
                expires_at=now + dt.timedelta(hours=1),
                refresh_owner="daimon",
                now=now,
            )
    runtime = McpRuntime(
        session_factory=fire.sessions,
        client=client,
        settings=settings,
        deployment_default=DeploymentDefault(),
        fernet=fernet,
    )
    relay = build_connector_relay(runtime, case.auth, PUBLIC, signed=case.signed)
    relay._open = case.ordinary.open  # pyright: ignore[reportPrivateUsage]  # outside transport
    case.relay = relay
    case.app = Starlette(
        routes=[
            Route(
                RELAY_ROUTE,
                build_identity_relay_route(case.signed, auth=case.auth),
                methods=RELAY_METHODS,
            ),
            Route(CONNECTOR_ROUTE, relay.handle, methods=["GET", "POST", "DELETE"]),
        ]
    )
    return case


@pytest.fixture(autouse=False)
def _live_door_clock(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]
    monkeypatch.setattr(test_signed_evidence, "_NOW", dt.datetime.now(dt.UTC))


@pytest.mark.usefixtures("_live_door_clock")
@pytest.mark.parametrize(
    ("shape", "read_setup"),
    [
        ("owner_fire", "private"),
        ("person_dm", "private"),
        ("person_team_room", True),
        ("room_job_thread", True),
        ("thread_wake", True),
        ("foreign_sender", "private"),
        ("gone", "private"),
    ],
    ids=lambda value: value if isinstance(value, str) else None,
    indirect=["read_setup"],
)
async def test_real_door_compares_minted_facts(
    both: Both,
    shape: str,
    db_nullpool_engine: AsyncEngine,
) -> None:
    setup, receiver, settings = both.setup, both.wire, both.settings
    settings.features["provider_dm_signing"] = "on"
    await _hosted_credential(setup, PERSISTENT_WORKSPACE)
    origin = setup.origin
    room_fire: tuple[uuid.UUID, uuid.UUID] | None = None
    if shape == "owner_fire":
        await setup.change_origin(
            human_invocation=False,
            attended=False,
            platform_message_id=None,
            platform_channel_id=None,
            parent_channel_id=origin.thread_id,
            lease_holder=setup.lease.holder,
            lease_fence=setup.lease.fence,
        )
    elif shape == "room_job_thread":
        room_routine = await _make_routine(
            setup.sessions,
            _Person(origin.tenant_id, origin.account_id, setup.issued.facts.authority.agent_id),
            owner=ASKER,
            agent_id=AGENT,
            destination_kind="channel",
            destination_id=origin.parent_channel_id,
        )
        room_thread = routine_scope_thread(room_routine)
        old_slot = setup.lease.slot
        room_channel = ChannelRef(
            tenant_id=str(origin.tenant_id),
            platform="discord",
            channel_id=origin.parent_channel_id,
        )
        new_slot = Slot(
            thread=ThreadRef(channel=room_channel, thread_id=room_thread),
            account_id=old_slot.account_id,
        )
        async with setup.sessions.begin() as db:
            await set_channel_backend(
                db,
                room_channel,
                BackendConfig(backend="openai", model="gpt-5.2"),
            )
            await mux_state.put_binding(
                db,
                ProviderBinding(
                    id="room-job-binding",
                    thread=new_slot.thread,
                    provider=PERSISTENT_WORKSPACE.provider,
                    profile=PERSISTENT_WORKSPACE.profile_id,
                    native_refs={"session": "room-job", "agent": AGENT},
                    generation=1,
                    config_revision=1,
                    legacy_account_id=new_slot.account_id,
                ),
                expected_generation=0,
            )
            room_lease = await mux_state.acquire_lease(
                db,
                new_slot,
                holder="room-worker",
                turn_id="room-job",
                clock=setup.clock.read,
                ttl=dt.timedelta(seconds=90),
            )
            room_execution = uuid.uuid4()
            room_row = await get_routine(db, room_routine, tenant_id=origin.tenant_id)
            assert room_row is not None
            await db.execute(
                text(
                    "INSERT INTO lead_intake_executions "
                    "(tenant_id, id, routine_id, expires_at, routine_revision) "
                    "VALUES (:tenant, :id, :routine, now() + interval '5 minutes', :revision)"
                ),
                {
                    "tenant": origin.tenant_id,
                    "id": room_execution,
                    "routine": room_routine,
                    "revision": await revision_now(db, room_row),
                },
            )
        room_fire = room_routine, room_execution
        await setup.change_mapping(thread_id=room_thread)
        await setup.change_origin(
            thread_id=room_thread,
            platform_channel_id=room_thread,
            human_invocation=False,
            attended=False,
            platform_message_id=None,
            memory_read_only=True,
            lease_holder=room_lease.holder,
            lease_fence=room_lease.fence,
        )
    elif shape == "foreign_sender":
        await setup.change_origin(sender_foreign=True)
    person = _Person(origin.tenant_id, origin.account_id, setup.issued.facts.authority.agent_id)
    if room_fire is None:
        routine = await _make_routine(
            setup.sessions, person, owner=ASKER, agent_id=AGENT, destination_kind="dm"
        )
        execution = uuid.uuid4()
        async with setup.sessions.begin() as db:
            row = await get_routine(db, routine, tenant_id=origin.tenant_id)
            assert row is not None
            revision = await revision_now(db, row)
            await db.execute(
                text(
                    "INSERT INTO lead_intake_executions "
                    "(tenant_id, id, routine_id, expires_at, routine_revision) "
                    "VALUES (:tenant, :id, :routine, now() + interval '5 minutes', :revision)"
                ),
                {
                    "tenant": origin.tenant_id,
                    "id": execution,
                    "routine": routine,
                    "revision": revision,
                },
            )
    else:
        routine, execution = room_fire
        async with setup.sessions() as db:
            row = await get_routine(db, routine, tenant_id=origin.tenant_id)
            assert row is not None
    tokens: list[str] = []
    for facts in (False, True):
        now = dt.datetime.now(dt.UTC)
        async with setup.sessions.begin() as db:
            token = await mint_agent_mcp_token(
                db,
                account_id=origin.account_id,
                tenant_id=origin.tenant_id,
                agent_id=person.agent_id,
                label=OPENAI_TEMPLATE_MCP_LABEL,
                secret=DOOR_SECRET.encode(),
                now=now,
                ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]
                chat_execution=True,
                surface="provider_turn",
                template_turn=True,
                routine_fire=(routine, execution),
                settings=settings,
                dm_routine_relay=DmRoutineRelay(
                    routine,
                    ASKER,
                    execution,
                    row.updated_at.isoformat(),
                    setup.origin.parent_channel_id,
                )
                if facts
                else None,
                dm_owner=ASKER,
                private_kind=facts or shape in {"person_dm", "person_team_room"},
            )
        with execution_origin(origin.id):
            token = await bind_execution_session(
                setup.sessions,
                token=token,
                secret=DOOR_SECRET.encode(),
                scope=Scope(
                    tenant_id=str(origin.tenant_id),
                    account_id=str(origin.account_id),
                    principal_id="owner",
                    authorization_id="fire",
                ),
                agent_id=person.agent_id,
                now=now,
            )
        tokens.append(token)
    if shape == "thread_wake":
        await setup.change_origin(chat_session_id="old-grant")
        await _continuation(
            setup.sessions,
            person,
            reason="timer",
            thread=origin.thread_id,
            parent=origin.parent_channel_id,
            grant=str(origin.id),
        )
    elif shape == "gone":
        await setup.change_origin(expires_at=dt.datetime.now(dt.UTC) - dt.timedelta(minutes=1))
    logged = (
        CallLog(async_sessionmaker(db_nullpool_engine, expire_on_commit=False), gather_s=0.01)
        if shape in {"person_dm", "owner_fire"}
        else None
    )
    if logged is None:
        both.start()
    else:
        both.app = create_mcp_app(
            settings=settings,
            sessionmaker=setup.sessions,
            anthropic=both.client,
            call_log=logged,
        )
    both.token = tokens[0]
    await both.address(reply=_reply(RESULT))  # Warm the hosted call's discovery cache.
    await both.connection(reply=_reply(RESULT, connection=True))
    responses: list[
        tuple[
            dict[str, object],
            list[WireCall],
            dict[str, object],
            list[WireCall],
            dict[str, object],
            list[WireCall],
        ]
    ] = []
    for token in tokens:
        both.token = token
        before = len(receiver.calls)
        address = await both.address(reply=_reply(RESULT))
        address_calls = cast("list[WireCall]", receiver.calls[before:])
        before = len(receiver.calls)
        connection = await both.connection(reply=_reply(RESULT, connection=True))
        connection_calls_for_row = cast("list[WireCall]", receiver.calls[before:])
        before = len(receiver.calls)
        listing = await both.address(reply=_reply(RESULT), listing=True)
        responses.append(
            (
                address,
                address_calls,
                connection,
                connection_calls_for_row,
                listing,
                cast("list[WireCall]", receiver.calls[before:]),
            )
        )
    address_calls = [
        [call for call in column[1] if call[0]["method"] == "tools/call"] for column in responses
    ]
    connection_calls = [
        [call for call in column[3] if call[0]["method"] == "tools/call"] for column in responses
    ]
    address_list_calls = [
        [call for call in column[5] if call[0]["method"] == "tools/list"] for column in responses
    ]
    main_lists = shape in {"person_dm", "person_team_room", "room_job_thread"}
    assert len(address_list_calls[0]) == int(main_lists), (
        shape,
        address_list_calls,
    )
    listed = cast("list[dict[str, object]]", responses[0][4].get("tools"))
    assert isinstance(listed, list)
    assert [tool["name"] for tool in listed] == (["read", "summary"] if main_lists else []), (
        shape,
        responses[0][4],
    )
    assert responses[1][4].get("tools") == [], (shape, responses[1][4])
    assert address_list_calls[1] == [], (shape, address_list_calls)
    # The door's address keeps main's no-facts dispatch. The connection's place
    # rule can narrow listing with the feature On, even without DM facts.
    main_address = shape in {"person_dm", "person_team_room"}
    main_connection = shape == "room_job_thread"
    assert (len(address_calls[0]), len(connection_calls[0])) == (
        int(main_address),
        int(main_connection),
    ), (shape, responses)
    assert (len(address_calls[1]), len(connection_calls[1])) == (0, int(shape == "owner_fire")), (
        shape,
        responses,
    )
    for route, paired in (("address", address_calls), ("connection", connection_calls)):
        sent = (bool(paired[0]), bool(paired[1]))
        if sent[0] != sent[1]:
            assert DOOR_ADMISSION_DIFFERENCES[(shape, route)] == sent
        else:
            assert (shape, route) not in DOOR_ADMISSION_DIFFERENCES

    def wording(response: dict[str, object]) -> str:
        parts = cast("list[dict[str, object]]", response["content"])
        return str(parts[0]["text"])

    connection_unavailable = UNKNOWN + " " + NOT_IN_A_RUN.format(names="tools")
    no_facts_address = {
        "owner_fire": REFUSE_NO_ELIGIBLE_SPACE,
        "person_dm": "28",
        "person_team_room": "28",
        "room_job_thread": REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
        "thread_wake": REFUSE_NO_ELIGIBLE_SPACE,
        "foreign_sender": REFUSE_UNVERIFIED_PRIVATE_CHAT,
        "gone": REFUSE_NO_ELIGIBLE_SPACE,
    }
    assert wording(responses[0][0]) == no_facts_address[shape]
    assert wording(responses[1][0]) == REFUSE_UNVERIFIED_ROUTINE_DESTINATION
    assert wording(responses[0][2]) == (
        "28" if shape == "room_job_thread" else connection_unavailable
    )
    assert wording(responses[1][2]) == (
        "28"
        if shape == "owner_fire"
        else REFUSE_UNVERIFIED_ROUTINE_DESTINATION
        if shape == "room_job_thread"
        else connection_unavailable
    )
    if shape == "room_job_thread":
        access = await DaimonJWTVerifier(
            secret=DOOR_SECRET.encode(), sessionmaker=setup.sessions, settings=settings
        ).verify_token(tokens[0])
        assert access is not None
        unsealed_main = dict(access.claims) | {SEAL_CLAIM: []}
        main_credential = _run_credential(
            unsealed_main, relay_turn(unsealed_main), routine_scope_thread(routine), dm_facts=True
        )
        assert isinstance(main_credential, SessionCredential)
        assert main_credential.seal_ids == frozenset()
    if shape == "owner_fire":
        both.token = tokens[1]
        transport = httpx.ASGITransport(app=both.app)
        async with httpx.AsyncClient(transport=transport, base_url="https://app.example") as http:
            for method in ("initialize", "ping"):
                before = len(receiver.calls)
                answer = await http.post(
                    PATH,
                    headers={"authorization": f"Bearer {both.token}"},
                    json={"jsonrpc": "2.0", "id": 1, "method": method},
                )
                assert answer.json()["result"]["content"][0]["text"] == (
                    REFUSE_UNVERIFIED_ROUTINE_DESTINATION
                )
                assert receiver.calls[before:] == []
            before = len(receiver.calls)
            notice = await http.post(
                PATH,
                headers={"authorization": f"Bearer {both.token}"},
                json={"jsonrpc": "2.0", "method": "notifications/initialized"},
            )
            assert notice.status_code == 403
            assert receiver.calls[before:] == []
        both.token = tokens[1]
        proven_discovery = wording(await both.daimon("what_can_i_use"))
        proven_find = wording(await both.daimon("find_tools", query="read"))
        both.token = tokens[0]
        unproven_discovery = wording(await both.daimon("what_can_i_use"))
        unproven_find = wording(await both.daimon("find_tools", query="read"))
        assert "tools" in proven_discovery and "read" in proven_find, (
            proven_discovery,
            proven_find,
        )
        assert proven_discovery != unproven_discovery and proven_find != unproven_find, (
            proven_discovery,
            unproven_discovery,
            proven_find,
            unproven_find,
        )
        assert NOT_IN_A_RUN.format(names="tools") in unproven_discovery, unproven_discovery
        settings.features["provider_dm_signing"] = "off"
        both.start()
        receiver.replies.extend([_json_reply(LISTING)] * 4)
        off_discovery = wording(await both.daimon("what_can_i_use"))
        assert "tools" in off_discovery and NOT_IN_A_RUN.format(names="tools") not in off_discovery
        receiver.replies.clear()
        settings.features["provider_dm_signing"] = "on"
        both.start()
        access = await DaimonJWTVerifier(
            secret=DOOR_SECRET.encode(), sessionmaker=setup.sessions, settings=settings
        ).verify_token(tokens[1])
        assert access is not None
        good_payload = dict(access.claims)
        assert isinstance(
            _run_credential(
                good_payload, relay_turn(good_payload), origin.thread_id, dm_facts=True
            ),
            SessionCredential,
        )
        direct_relay = build_connector_relay(
            McpRuntime(
                session_factory=setup.sessions,
                client=both.client,
                settings=settings,
                deployment_default=DeploymentDefault(),
            ),
            DaimonJWTVerifier(
                secret=DOOR_SECRET.encode(), sessionmaker=setup.sessions, settings=settings
            ),
            PUBLIC,
        )
        direct_message: dict[str, JsonValue] = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
        for altered, reason in (
            (good_payload | {"dm_routine": []}, "routine_malformed"),
            (good_payload | {SESSION_KIND_CLAIM: "room"}, "caller_not_proven"),
            (good_payload, "connection_required"),
        ):
            before = len(receiver.calls)
            with capture_logs() as logs:
                await direct_relay.answer("tools", altered, direct_message, b"{}")
            assert [
                event["reason"] for event in logs if event["event"] == "door.hosted_request_refused"
            ] == [reason]
            assert receiver.calls[before:] == []
        for malformed in ([], "", [""], "true", 123):
            payload = pyjwt.decode(tokens[1], DOOR_SECRET.encode(), algorithms=["HS256"])
            payload[SEAL_CLAIM] = malformed
            checked = good_payload | {SEAL_CLAIM: malformed}
            refused_credential = _run_credential(
                checked, relay_turn(checked), origin.thread_id, dm_facts=True
            )
            assert isinstance(refused_credential, SignedRefused)
            assert refused_credential.reason == "caller_not_proven"
            both.token = pyjwt.encode(payload, DOOR_SECRET.encode(), algorithm="HS256")
            before = len(receiver.calls)
            refused = await both.connection(reply=_reply(RESULT, connection=True))
            assert wording(refused) == "malformed seal binding"
            assert receiver.calls[before:] == []
        google: dict[str, JsonValue] = {
            "name": "google_mail_find",
            "description": "Find mail",
            "inputSchema": {"type": "object"},
            "annotations": {"readOnlyHint": True},
        }
        async with setup.sessions.begin() as db:
            (conn,) = await connection_store.list_connections(db, tenant_id=origin.tenant_id)
            await review.note_listing(db, conn, [google])
            assert await connection_store.set_level(
                db,
                tenant_id=origin.tenant_id,
                connection_id=conn.id,
                name="google_mail_find",
                level="full",
            )
        both.settings = _with_own_google(settings)
        both.start()
        both.token = tokens[1]
        listing = json.dumps({"jsonrpc": "2.0", "id": 1, "result": {"tools": [google]}}).encode()
        receiver.replies.extend([_json_reply(listing), _reply(RESULT, connection=True)])
        before = len(receiver.calls)
        denied = await both.daimon(
            "use_tool", connection="tools", tool="google_mail_find", arguments={}
        )
        receiver.replies.clear()
        assert wording(denied) == REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE
        assert all(call[0]["method"] != "tools/call" for call in receiver.calls[before:])
        async with setup.sessions.begin() as db:
            memory_token = await mint_agent_mcp_token(
                db,
                account_id=origin.account_id,
                tenant_id=origin.tenant_id,
                agent_id=person.agent_id,
                label=OPENAI_TEMPLATE_MCP_LABEL,
                secret=DOOR_SECRET.encode(),
                now=dt.datetime.now(dt.UTC),
                ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]
                chat_execution=True,
                surface="provider_turn",
                template_turn=True,
                routine_fire=(routine, execution),
                settings=settings,
                dm_routine_relay=DmRoutineRelay(
                    routine,
                    ASKER,
                    execution,
                    row.updated_at.isoformat(),
                    setup.origin.parent_channel_id,
                ),
                dm_owner=ASKER,
                private_kind=True,
                host_builtins=True,
            )
        with execution_origin(origin.id):
            memory_token = await bind_execution_session(
                setup.sessions,
                token=memory_token,
                secret=DOOR_SECRET.encode(),
                scope=Scope(
                    tenant_id=str(origin.tenant_id),
                    account_id=str(origin.account_id),
                    principal_id="owner",
                    authorization_id="fire",
                ),
                agent_id=person.agent_id,
                now=dt.datetime.now(dt.UTC),
            )
        memory_requests: list[httpx.Request] = []

        def memory_transport(request: httpx.Request) -> httpx.Response:
            memory_requests.append(request)
            return httpx.Response(500)

        settings.anthropic.api_key = SecretStr("offline-memory-test-key")
        memory_runtime = McpRuntime(
            session_factory=setup.sessions,
            client=build_fake_anthropic(memory_transport),
            settings=settings,
            deployment_default=DeploymentDefault(),
        )
        audit_started = asyncio.Event()
        release_audit = asyncio.Event()

        class PausedAuditSession(AsyncSession):
            async def flush(self, objects: Any = None) -> None:
                if any(getattr(row, "tool_name", None) == "memory_create" for row in self.new):
                    await self.connection()
                    audit_started.set()
                    await release_audit.wait()
                await super().flush(objects)

        audited_sessions = async_sessionmaker(
            setup.engine, class_=PausedAuditSession, expire_on_commit=False
        )
        async with _audited_tool_app(
            "memory proof",
            memory_runtime,
            settings,
            audited_sessions,
            DOOR_SECRET.encode(),
            register_agent_memory_tools,
        ) as memory_app:
            for memory_credential, expected in (
                (memory_token, "read-only"),
                (tokens[1], "Memory is off when nobody is in the conversation"),
            ):
                answer = await call_mcp_tool(
                    memory_app,
                    token=memory_credential,
                    name="memory_create",
                    arguments={
                        "origin_context_id": str(origin.id),
                        "path": "/not_written.md",
                        "content": "do not store",
                    },
                )
                result = cast("dict[str, object]", answer["result"])
                assert expected.lower() in wording(result).lower()
            async with hang_limit("audit write to hold a decision connection"):
                await audit_started.wait()
            asyncio.get_running_loop().call_soon(release_audit.set)
        assert not setup.checkouts, "the bare app waits for its own audit writes"
        async with setup.sessions() as audit_reader:
            audit_rows = await list_events(audit_reader, tenant_id=origin.tenant_id)
        assert any(row.tool_name == "memory_create" for row in audit_rows)
        assert memory_requests == [], "a refused write never reaches the memory store"
    for paired in (address_calls, connection_calls):
        for column in paired:
            if column:
                assert cast("dict[str, object]", column[0][0]["params"])["name"] == "read"
    if logged is not None:
        await logged.close()
        async with async_sessionmaker(db_nullpool_engine)() as db:
            placed = (
                await db.execute(
                    text(
                        "SELECT place, entry FROM company_data_calls "
                        "WHERE tenant_id = :tenant ORDER BY at, id"
                    ),
                    {"tenant": origin.tenant_id},
                )
            ).all()
        expected_places = (
            [("private", "routine")] * 3
            if shape == "person_dm"
            else [(None, "routine")] * 2 + [("private", "routine")] * 2
        )
        assert placed == expected_places, placed
    assert not setup.checkouts, "the comparison returns every decision connection"


@pytest.mark.usefixtures("_live_door_clock")
@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_native_stored_agent_uses_the_proven_connection_place_and_off_is_main(
    both: Both,
) -> None:
    setup, settings = both.setup, both.settings
    settings.features["provider_dm_signing"] = "on"
    await _hosted_credential(setup, PERSISTENT_WORKSPACE)
    origin = setup.origin
    owner = Scope(
        tenant_id=str(origin.tenant_id),
        account_id=str(origin.account_id),
        principal_id="owner",
        authorization_id="fire",
    )
    native = await SelfHostedAgents(setup.sessions).create(
        owner,
        AgentSpec(
            name="native reader",
            model=ModelRef(provider="openai", id="gpt-5.2"),
            system="Read for the owner.",
        ),
        key="native-reader",
    )
    native_id = native.ref.id
    derived = derive_agent_uuid(tenant_id=origin.tenant_id, ma_agent_id=native_id)
    async with setup.sessions.begin() as db:
        binding = await mux_state.read_execution_binding(db, setup.lease.slot, lock=False)
        assert isinstance(binding, ProviderBinding)
        await mux_state.put_binding(
            db,
            ProviderBinding(
                id=binding.id,
                thread=binding.thread,
                provider=binding.provider,
                profile=binding.profile,
                native_refs={"session": "native-fire", "agent": native_id},
                generation=binding.generation + 1,
                config_revision=binding.config_revision,
                legacy_account_id=binding.legacy_account_id,
            ),
            expected_generation=binding.generation,
        )
        await set_feature_value(
            db,
            tenant_id=origin.tenant_id,
            target=FeatureTarget("agent", agent_id=native_id),
            key="agent_connections",
            value="on",
            set_by=None,
            surface="cli",
        )
    await setup.change_origin(
        responder_ma_agent_id=native_id,
        responder_name="native reader",
        human_invocation=False,
        attended=False,
        platform_message_id=None,
        platform_channel_id=None,
        parent_channel_id=origin.thread_id,
        lease_holder=setup.lease.holder,
        lease_fence=setup.lease.fence,
    )
    person = _Person(origin.tenant_id, origin.account_id, derived)
    routine = await _make_routine(
        setup.sessions, person, owner=ASKER, agent_id=native_id, destination_kind="dm"
    )
    execution = uuid.uuid4()
    async with setup.sessions.begin() as db:
        row = await get_routine(db, routine, tenant_id=origin.tenant_id)
        assert row is not None
        await db.execute(
            text(
                "INSERT INTO lead_intake_executions "
                "(tenant_id, id, routine_id, expires_at, routine_revision) "
                "VALUES (:tenant, :id, :routine, now() + interval '5 minutes', :revision)"
            ),
            {
                "tenant": origin.tenant_id,
                "id": execution,
                "routine": routine,
                "revision": await revision_now(db, row),
            },
        )
    tokens: list[str] = []
    for facts in (False, True):
        now = dt.datetime.now(dt.UTC)
        async with setup.sessions.begin() as db:
            token = await mint_agent_mcp_token(
                db,
                account_id=origin.account_id,
                tenant_id=origin.tenant_id,
                agent_id=derived,
                label=OPENAI_TEMPLATE_MCP_LABEL,
                secret=DOOR_SECRET.encode(),
                now=now,
                ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]
                chat_execution=True,
                surface="provider_turn",
                template_turn=True,
                routine_fire=(routine, execution),
                settings=settings,
                dm_routine_relay=DmRoutineRelay(
                    routine, ASKER, execution, row.updated_at.isoformat(), origin.parent_channel_id
                )
                if facts
                else None,
                dm_owner=ASKER,
                private_kind=facts,
            )
        with execution_origin(origin.id):
            token = await bind_execution_session(
                setup.sessions,
                token=token,
                secret=DOOR_SECRET.encode(),
                scope=owner,
                agent_id=derived,
                now=now,
            )
        tokens.append(token)
    both.start()
    both.wire.replies.extend([_json_reply(LISTING)] * 10)

    def content(reply: dict[str, object]) -> str:
        return str(cast("list[dict[str, object]]", reply["content"])[0]["text"])

    both.token = tokens[1]
    proven = content(await both.daimon("what_can_i_use"))
    found = content(await both.daimon("find_tools", query="read"))
    assert "tools" in proven and "read" in found, (proven, found)
    both.token = tokens[0]
    unproven = content(await both.daimon("what_can_i_use"))
    assert NOT_IN_A_RUN.format(names="tools") in unproven, unproven
    settings.features["provider_dm_signing"] = "off"
    both.start()
    assert content(await both.daimon("what_can_i_use")) == unproven
    both.wire.replies.clear()


ORIGINS: Final = (
    "owner_fire",
    "person_dm",
    "person_contained",
    "room_job_thread",
    "thread_wake",
    "foreign_sender",
    "gone",
)
ROUTES: Final = ("signed", "unsigned")
# The no-facts column is main's observed tools/call outcome for each real origin.
MAIN_SENT: Final[dict[str, set[str]]] = {
    "signed": {"room_job_thread"},
    "unsigned": {
        "owner_fire",
        "person_dm",
        "person_contained",
        "room_job_thread",
        "thread_wake",
        "foreign_sender",
    },
}
# The only outbound-call differences in the connector matrix. A room job cannot get
# DM facts from the production mint; its facts-bearing column probes a refused credential.
SIGNED_DIFFERENCES: Final[dict[str, tuple[bool, bool]]] = {
    "owner_fire": (False, True),
    "room_job_thread": (True, False),
}


async def _origin(fire: Fire, shape: str) -> None:
    if shape == "person_dm":
        await fire.sql(
            "UPDATE turn_origins SET human_invocation = true, attended = true, "
            "platform_channel_id = '555', platform_message_id = 'm-1'"
        )
    elif shape in ("person_contained", "room_job_thread"):
        await fire.sql(
            "UPDATE turn_origins SET parent_channel_id = 'chan-1', thread_id = 'thr-1', "
            "platform_channel_id = 'thr-1'"
            + (
                ", human_invocation = true, attended = true, platform_message_id = 'm-1'"
                if shape == "person_contained"
                else ""
            )
        )
        await _facts(fire.sessions, fire.person, {"chan-1": CONTAINED})
        if shape == "room_job_thread":
            routine = await _relay_routine(
                fire.sessions,
                fire.person,
                owner=OWNER,
                destination_kind="channel",
                destination_id="chan-1",
            )
            execution = uuid.uuid4()
            async with fire.sessions.begin() as db:
                row = await get_routine(db, routine, tenant_id=fire.person.tenant_id)
                assert row is not None
                revision = await revision_now(db, row)
                await db.execute(
                    text(
                        "INSERT INTO lead_intake_executions "
                        "(tenant_id, id, routine_id, expires_at, routine_revision) "
                        "VALUES (:tenant, :id, :routine, now() + interval '5 minutes', :revision)"
                    ),
                    {
                        "tenant": fire.person.tenant_id,
                        "id": execution,
                        "routine": routine,
                        "revision": revision,
                    },
                )
                await db.execute(
                    text(
                        "UPDATE turn_origins SET thread_id = :thread, "
                        "platform_channel_id = :thread WHERE id = :origin"
                    ),
                    {"thread": routine_scope_thread(routine), "origin": fire.origin.id},
                )
            fire.routine_id = routine
            fire.turn = replace(fire.turn, execution_id=execution)
            fire.claims["dm_routine"] = {
                "owner": OWNER,
                "channel": "555",
                "revision": row.updated_at.isoformat(),
            }
    elif shape == "thread_wake":
        await fire.sql("UPDATE turn_origins SET chat_session_id = 'old-grant'")
        await _continuation(
            fire.sessions,
            fire.person,
            reason="timer",
            thread="thr-1",
            parent="chan-1",
            grant=str(fire.origin.id),
        )
        await fire.sql(f"UPDATE task_continuations SET requester_external_user_id = '{OWNER}'")
        await _facts(fire.sessions, fire.person, {"chan-1": CONTAINED})
    elif shape == "foreign_sender":
        await fire.sql("UPDATE turn_origins SET sender_foreign = true")
    elif shape == "gone":
        await fire.sql("UPDATE turn_origins SET expires_at = now() - interval '1 minute'")


def _calls(case: Case) -> list[dict[str, object]]:
    return [
        json.loads(request.content)
        for request in case.upstream.requests
        if json.loads(request.content)["method"] == "tools/call"
    ]


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("shape", ORIGINS)
async def test_minted_credential_changes_only_the_signed_connector(
    db_session_factory: Sessions,
    route: str,
    shape: str,
) -> None:
    fire = await _fire(db_session_factory)
    if shape not in ("gone", "thread_wake"):
        await _origin(fire, shape)
    credentials = [await _mint(fire, facts=facts) for facts in (False, True)]
    if shape in ("gone", "thread_wake"):
        await _origin(fire, shape)
    observed: list[tuple[bool, bool, str]] = []
    for facts, credential in zip((False, True), credentials, strict=True):
        case = await _production_case(fire, unsigned=route == "unsigned")
        case.credential = credential
        response_text = (await case.rpc("tools/call", {"name": "read", "arguments": {}})).text
        sent = bool(_calls(case) if route == "signed" else case.ordinary.calls)
        observed.append((facts, sent, response_text))
        if not sent:
            assert _calls(case) == []
        if sent and route == "signed":
            assert _calls(case)[-1]["params"] == {"name": "read", "arguments": {}}
            assert case.claims()["room"] == ("dm" if shape == "owner_fire" else "contained")
        if sent and route == "unsigned":
            assert case.ordinary.calls == ["read"]
            assert case.ordinary.tokens == {"Bearer connector-key"}
    assert observed[0][1] is (shape in MAIN_SENT[route]), (route, shape, observed)
    if route == "unsigned" or shape not in SIGNED_DIFFERENCES:
        assert observed[0][2] == observed[1][2], (route, shape, observed)
    expected = (
        SIGNED_DIFFERENCES.get(shape, (observed[0][1], observed[0][1]))
        if route == "signed"
        else (observed[0][1], observed[0][1])
    )
    assert (observed[0][1], observed[1][1]) == expected, (route, shape, observed)


@pytest.mark.parametrize("provider", ["claude", "gemini"])
@pytest.mark.parametrize("tool", ["read", "write"])
async def test_proven_dm_fire_sends_the_shared_key_on_calls_and_writes(
    db_session_factory: Sessions,
    provider: Literal["claude", "gemini"],
    tool: str,
) -> None:
    fire = await _fire(db_session_factory)
    server = fire.server.model_copy(update={"auth": "bearer"})
    case = await _production_case(
        fire, server=server, provider=provider, permissions={"read": "auto", "write": "auto"}
    )
    assert case.settings is not None
    case.settings.tool_safety = case.settings.tool_safety.model_copy(
        update={"enabled": True, "unattended_writes": (f"{KEY}/write",)},
    )
    case.credential = fire.claude_token if provider == "claude" else await _mint(fire, facts=True)
    answer = await case.rpc("tools/call", {"name": tool, "arguments": {}})
    assert "company data" in answer.text, (answer.text, case.refusals())
    assert _calls(case)[-1]["params"] == {"name": tool, "arguments": {}}
    assert {request.headers["authorization"] for request in case.upstream.requests} == {
        f"Bearer {STATIC_KEY}"
    }
    if provider == "gemini":
        main = await _production_case(
            fire, server=server, permissions={"read": "auto", "write": "auto"}
        )
        main.credential = await _mint(fire, facts=False)
        await main.rpc("tools/call", {"name": tool, "arguments": {}})
        assert _calls(main) == [], "main refuses a hosted fire without DM facts"


async def test_fixed_key_sends_nothing_when_a_minted_fire_is_disabled(
    db_session_factory: Sessions,
) -> None:
    fire = await _fire(db_session_factory)
    server = fire.server.model_copy(update={"auth": "bearer"})
    case = await _production_case(fire, server=server)
    case.credential = await _mint(fire, facts=True)
    async with fire.sessions.begin() as db:
        await db.execute(
            text("UPDATE routines SET enabled = false WHERE id = :routine"),
            {"routine": fire.routine_id},
        )
    answer = await case.rpc("tools/call", {"name": "read", "arguments": {}})
    assert "caller_not_proven" in case.refusals(), answer.text
    assert case.upstream.requests == []


@pytest.mark.parametrize("declared", [False, True], ids=["signed", "declared"])
async def test_minted_facts_leave_a_connection_on_its_main_route(
    scene: Scene,
    declared: bool,
) -> None:
    class RecordedServer(Server):
        def __init__(self) -> None:
            super().__init__(["create_issue", "list_issues"])
            self.requests: list[httpx.Request] = []

        async def __call__(self, request: httpx.Request) -> httpx.Response:
            self.requests.append(request)
            return await super().__call__(request)

    remote = RecordedServer()
    scene.server = remote
    routine = await _routine(scene, "u-ana", destination="dm")
    await scene.allow()
    async with scene.sessions.begin() as db:
        await db.execute(
            text(
                "UPDATE connections SET sign_in = 'signed', signed_server = 'records' "
                "WHERE key = 'tracker'"
            )
        )
        row = await get_routine(db, routine, tenant_id=scene.turns.tenant.id)
        assert row is not None
        revision = row.updated_at.isoformat()
    settings = _connection_settings(provider_dm_signing="on")
    key = generate_signing_key()
    common = dict(
        name="records",
        url="https://tracker.example.com/mcp",
        issuer="daimon",
        audience="records",
        workspaces=frozenset({f"discord:{scene.turns.tenant.external_id}"}),
        agents=("Analyst",),
        channel_scoped=False,
    )
    server = (
        DoorServer.model_validate(common | {"door": {"tools": [["list_issues", "read"]]}})
        if declared
        else SignedIdentityServer.model_validate(common | {"connection": True})
    )
    async with scene.sessions.begin() as db:
        await db.execute(
            text(
                "UPDATE connections SET kept_to_spaces = :spaces, "
                "answers_per_person = :person WHERE key = 'tracker'"
            ),
            {"spaces": declared, "person": server.answers_per_person},
        )
    settings = settings.model_copy(
        update={
            "mcp_identity": McpIdentitySettings(
                signing_key=SecretStr(encode_seed(key)),
                servers=[server],
            ),
        }
    )
    scene.configure(settings)
    runtime = scene.turns.runtime
    assert runtime.connections is not None
    scene.turns.runtime = replace(
        runtime,
        connections=replace(
            runtime.connections,
            upstream=replace(runtime.connections.upstream, identity=settings.mcp_identity),
        ),
    )
    async with _routine_run(scene, routine) as run:
        assert run.execution_id is not None
        origin = await scene.turns.turn(
            dm=True,
            attended=False,
            human_invocation=False,
            platform_message_id=None,
            own_dm_reach=True,
        )
        for facts in (False, True):
            now = dt.datetime.now(dt.UTC)
            async with scene.sessions.begin() as db:
                token = await mint_agent_mcp_token(
                    db,
                    account_id=scene.turns.ana.id,
                    tenant_id=scene.turns.tenant.id,
                    agent_id=scene.turns.agent_id,
                    label=NO_CONFIRMATION_LABEL,
                    secret=b"s" * 32,
                    now=now,
                    ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]
                    chat_execution=True,
                    surface="provider_turn",
                    template_turn=True,
                    routine_fire=(routine, run.execution_id),
                    settings=settings,
                    dm_routine_relay=DmRoutineRelay(
                        routine, "u-ana", run.execution_id, revision, "555"
                    )
                    if facts
                    else None,
                    dm_owner="u-ana",
                    private_kind=True,
                )
            with execution_origin(origin.id):
                token = await bind_execution_session(
                    scene.sessions,
                    token=token,
                    secret=b"s" * 32,
                    scope=Scope(
                        tenant_id=str(scene.turns.tenant.id),
                        account_id=str(scene.turns.ana.id),
                        principal_id="owner",
                        authorization_id="fire",
                    ),
                    agent_id=scene.turns.agent_id,
                    now=now,
                )
            access = await DaimonJWTVerifier(
                secret=b"s" * 32,
                sessionmaker=scene.sessions,
                settings=settings,
            ).verify_token(token)
            assert access is not None
            assert ("dm_routine" in access.claims) is facts
            assert access.claims["routine_id"] == str(routine)
            assert access.claims["execution_id"] == str(run.execution_id)
            assert access.claims["chat_session_id"] == str(origin.id)
            if declared:
                assert "no connection by that name" in await _authenticated_connection_call(
                    scene, settings, token
                )
            else:
                assert (
                    await _authenticated_connection_call(scene, settings, token)
                    == "ran list_issues"
                )
    assert scene.server.called == ([] if declared else ["list_issues", "list_issues"])
    sent = [
        request
        for request in remote.requests
        if json.loads(request.content)["method"] == "tools/call"
    ]
    assert len(sent) == (0 if declared else 2)
    signed_claims: list[dict[str, object]] = []
    for request in sent:
        token = request.headers["authorization"].removeprefix("Bearer ")
        claims = pyjwt.decode(token, key.public_key(), algorithms=["EdDSA"], audience="records")
        assert claims["agent"] == str(scene.turns.agent_id)
        signed_claims.append({k: v for k, v in claims.items() if k not in {"iat", "exp", "jti"}})
    if not declared:
        assert signed_claims[0] == signed_claims[1], "facts do not change signed connection claims"


def test_dm_facts_have_one_reader_outside_the_mint_and_credential_check() -> None:
    """Scan every product module, including routes added after this test was written."""
    packages = Path(__file__).resolve().parents[3]
    found: list[tuple[str, str]] = []
    for path in packages.rglob("*.py"):
        if "tests" in path.parts or path.name.startswith("test_"):
            continue
        source = path.read_text()
        if "dm_routine" not in source:
            continue
        tree = ast.parse(source)

        def scan(node: ast.AST, module: str, function: str = "<module>") -> None:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                function = node.name
            if isinstance(node, ast.Constant) and node.value == "dm_routine":
                found.append((module, function))
            for child in ast.iter_child_nodes(node):
                scan(child, module, function)

        scan(tree, str(path.relative_to(packages)))
    assert set(found) == {
        ("adapters/mcp/daimon/adapters/mcp/provider_signing.py", "classify_provider_dm_job"),
        ("core/daimon/core/mcp_auth.py", "mint_agent_mcp_token"),
        ("core/daimon/core/mcp_auth.py", "registered_agent_claims_match"),
        ("core/daimon/core/routine_sandbox.py", "current_pin"),
    }
