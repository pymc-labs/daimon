"""The DM facts change only the signed connector's proof of an owner's fire."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import datetime as dt
import json
import uuid
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any, Final, Literal, cast

import httpx
import jwt as pyjwt
import pytest
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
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
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tools.connection_use import register_connection_use_tools
from daimon.core.company_data_calls import CallLog
from daimon.core.config import (
    DoorServer,
    McpIdentitySettings,
    Settings,
    SignedIdentityServer,
)
from daimon.core.mcp_auth import NO_CONFIRMATION_LABEL, bind_execution_session, mint_agent_mcp_token
from daimon.core.mcp_identity import DmRoutineRelay, encode_seed, generate_signing_key
from daimon.core.provider_routine import routine_scope_thread
from daimon.core.routine_approval import revision_now
from daimon.core.stores import mux_state
from daimon.core.stores.routines import get_routine
from daimon.core.turn_origin import execution_origin
from daimon.testing.asgi import call_mcp_tool
from fastmcp import FastMCP
from mux.contracts.ids import Scope, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.profiles.openai import PERSISTENT_WORKSPACE
from mux.state.lease import Slot
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from packages.core.tests import test_signed_evidence
from packages.core.tests.conftest import origin_clock as origin_clock
from packages.core.tests.test_door_decision import SECRET as DOOR_SECRET
from packages.core.tests.test_door_decision import read_setup as read_setup
from packages.core.tests.test_door_room_parity import _hosted_credential
from packages.core.tests.test_signed_evidence import AGENT, ASKER
from packages.core.tests.test_signed_evidence import certified_room as certified_room
from packages.core.tests.test_signed_evidence import sessions as sessions

from .hub.test_connections import Server
from .test_door_relay import signed_call as signed_call
from .test_door_relay import wire as wire
from .test_door_sender import RESULT, Both, _reply
from .test_door_sender import both as both
from .test_identity_relay import OWNER, SECRET, _Person
from .test_identity_relay import _routine as _make_routine
from .test_identity_relay import _routine as _relay_routine
from .test_identity_relay_room import CONTAINED, _facts
from .test_identity_relay_wake import _continuation
from .test_personal_decision import evidence_time as evidence_time
from .test_provider_signing_dm_routine import Fire, _fire
from .test_signed_servers_parity import KEY, STATIC_KEY, Case, _settings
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


async def _authenticated_connection_call(scene: Scene, settings: Settings, token: str) -> str:
    """Use the MCP bearer edge, identity middleware, and connection handler."""
    runtime = scene.turns.runtime
    verifier = DaimonJWTVerifier(secret=b"s" * 32, sessionmaker=scene.sessions, settings=settings)
    mcp = FastMCP("connection proof", auth=verifier)
    edge = IdentityMiddleware(
        subject_resolver=production_subject_resolver,
        tenant_resolver=production_tenant_resolver,
        role_resolver=production_role_resolver,
        agent_id_resolver=production_agent_id_resolver,
        is_admin_resolver=production_is_admin_resolver,
        internal_resolver=production_internal_resolver,
        sessionmaker=scene.sessions,
        settings=settings,
    )
    edge.attach_host_call_gate(HostCallGate(runtime, public_url="https://mcp.example.com/mcp"))
    mcp.add_middleware(edge)
    register_connection_use_tools(mcp, runtime)
    answer = await call_mcp_tool(
        mcp.http_app(path="/mcp", stateless_http=True),
        token=token,
        name="use_tool",
        arguments=READ,
    )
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
            private_kind=True,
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


@pytest.fixture(autouse=False)
def _live_door_clock(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]
    monkeypatch.setattr(test_signed_evidence, "_NOW", dt.datetime.now(dt.UTC))


@pytest.mark.usefixtures("_live_door_clock")
@pytest.mark.parametrize(
    ("shape", "read_setup"),
    [
        ("owner_fire", "private"),
        ("person_dm", "private"),
        ("person_contained", True),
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
    if shape == "owner_fire":
        await setup.change_origin(human_invocation=False, attended=False, platform_message_id=None)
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
        new_slot = Slot(
            thread=ThreadRef(channel=old_slot.thread.channel, thread_id=room_thread),
            account_id=old_slot.account_id,
        )
        async with setup.sessions.begin() as db:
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
            await db.execute(
                text(
                    "INSERT INTO lead_intake_executions "
                    "(tenant_id, id, routine_id, expires_at) "
                    "VALUES (:tenant, :id, :routine, now() + interval '5 minutes')"
                ),
                {"tenant": origin.tenant_id, "id": uuid.uuid4(), "routine": room_routine},
            )
        await setup.change_mapping(thread_id=room_thread)
        await setup.change_origin(
            thread_id=room_thread,
            platform_channel_id=room_thread,
            human_invocation=False,
            attended=False,
            platform_message_id=None,
            lease_holder=room_lease.holder,
            lease_fence=room_lease.fence,
        )
    elif shape == "foreign_sender":
        await setup.change_origin(sender_foreign=True)
    person = _Person(origin.tenant_id, origin.account_id, setup.issued.facts.authority.agent_id)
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
            {"tenant": origin.tenant_id, "id": execution, "routine": routine, "revision": revision},
        )
    tokens: list[str] = []
    for facts in (False, True):
        now = dt.datetime.now(dt.UTC)
        async with setup.sessions.begin() as db:
            token = await mint_agent_mcp_token(
                db,
                account_id=origin.account_id,
                tenant_id=origin.tenant_id,
                agent_id=person.agent_id,
                label=NO_CONFIRMATION_LABEL,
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
                private_kind=True,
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
        if shape == "person_dm"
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
        tuple[dict[str, object], list[WireCall], dict[str, object], list[WireCall]]
    ] = []
    for token in tokens:
        both.token = token
        before = len(receiver.calls)
        address = await both.address(reply=_reply(RESULT))
        address_calls = cast("list[WireCall]", receiver.calls[before:])
        before = len(receiver.calls)
        connection = await both.connection(reply=_reply(RESULT, connection=True))
        responses.append(
            (address, address_calls, connection, cast("list[WireCall]", receiver.calls[before:]))
        )
    assert responses[0][0] == responses[1][0]
    assert [call[0]["method"] for call in responses[0][1]] == [
        call[0]["method"] for call in responses[1][1]
    ]
    address_calls = [
        [call for call in column[1] if call[0]["method"] == "tools/call"] for column in responses
    ]
    assert len(address_calls[0]) == len(address_calls[1])
    assert responses[0][2] == responses[1][2]
    assert [call[0]["method"] for call in responses[0][3]] == [
        call[0]["method"] for call in responses[1][3]
    ]
    connection_calls = [
        [call for call in column[3] if call[0]["method"] == "tools/call"] for column in responses
    ]
    assert len(connection_calls[0]) == len(connection_calls[1])
    for paired in (address_calls, connection_calls):
        if paired[0]:
            assert paired[0][0][2].document == paired[1][0][2].document
            assert cast("dict[str, object]", paired[0][0][0]["params"])["name"] == "read"
            assert cast("dict[str, object]", paired[1][0][0]["params"])["name"] == "read"
    main_sent = shape in {"person_dm", "person_contained"}
    assert len(address_calls[0]) == len(connection_calls[0]) == int(main_sent)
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
        assert placed == [("private", "routine")] * 6, placed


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
        settings = _settings()
        settings.features["provider_dm_signing"] = "on"
        case = Case(fire.sessions, "gemini", fire.person, server=fire.server, settings=settings)
        if route == "unsigned":
            case.connector_url = "https://records.example.com/mcp"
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
    if route == "unsigned":
        assert observed[0][2] == observed[1][2], (route, shape, observed)
    assert observed[1][1] is (shape == "owner_fire" if route == "signed" else observed[0][1]), (
        route,
        shape,
        observed,
    )


@pytest.mark.parametrize("provider", ["claude", "gemini"])
@pytest.mark.parametrize("tool", ["read", "write"])
async def test_proven_dm_fire_sends_the_shared_key_on_calls_and_writes(
    db_session_factory: Sessions,
    provider: Literal["claude", "gemini"],
    tool: str,
) -> None:
    fire = await _fire(db_session_factory)
    settings = _settings()
    settings.features["provider_dm_signing"] = "on"
    settings.tool_safety = settings.tool_safety.model_copy(
        update={"enabled": True, "unattended_writes": (f"{KEY}/write",)},
    )
    server = fire.server.model_copy(update={"auth": "bearer"})
    case = Case(fire.sessions, provider, fire.person, server=server, settings=settings)
    case.connector_permissions = {"read": "auto", "write": "auto"}
    case.credential = fire.claude_token if provider == "claude" else await _mint(fire, facts=True)
    answer = await case.rpc("tools/call", {"name": tool, "arguments": {}})
    assert "company data" in answer.text, answer.text
    assert _calls(case)[-1]["params"] == {"name": tool, "arguments": {}}
    assert {request.headers["authorization"] for request in case.upstream.requests} == {
        f"Bearer {STATIC_KEY}"
    }
    if provider == "gemini":
        main = Case(fire.sessions, "gemini", fire.person, server=server, settings=settings)
        main.connector_permissions = case.connector_permissions
        main.credential = await _mint(fire, facts=False)
        await main.rpc("tools/call", {"name": tool, "arguments": {}})
        assert _calls(main) == [], "main refuses a hosted fire without DM facts"


async def test_fixed_key_sends_nothing_when_a_minted_fire_is_disabled(
    db_session_factory: Sessions,
) -> None:
    fire = await _fire(db_session_factory)
    settings = _settings()
    settings.features["provider_dm_signing"] = "on"
    server = fire.server.model_copy(update={"auth": "bearer"})
    case = Case(fire.sessions, "gemini", fire.person, server=server, settings=settings)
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
