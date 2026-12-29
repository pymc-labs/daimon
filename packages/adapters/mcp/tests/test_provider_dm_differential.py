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
from typing import Final, Literal, cast

import httpx
import jwt as pyjwt
import pytest
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.core.company_data_calls import CallLog
from daimon.core.config import DoorServer, DoorSettings, McpIdentitySettings, SignedIdentityServer
from daimon.core.mcp_auth import NO_CONFIRMATION_LABEL, bind_execution_session, mint_agent_mcp_token
from daimon.core.mcp_identity import DmRoutineRelay, encode_seed, generate_signing_key
from daimon.core.provider_routine import routine_scope_thread
from daimon.core.routine_approval import revision_now
from daimon.core.stores.routines import get_routine
from daimon.core.turn_origin import execution_origin
from fastmcp.exceptions import ToolError
from mux.contracts.ids import Scope
from pydantic import JsonValue, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .hub.test_connections import Server
from .test_identity_relay import OWNER, SECRET
from .test_identity_relay import _routine as _relay_routine
from .test_identity_relay_room import CONTAINED, _facts
from .test_identity_relay_wake import _continuation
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


ORIGINS: Final = (
    "owner_fire",
    "person_dm",
    "person_contained",
    "room_job_thread",
    "thread_wake",
    "foreign_sender",
    "gone",
)
ROUTES: Final = ("signed", "unsigned", "door", "door_connection")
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
    "door": {"person_dm", "person_contained", "room_job_thread"},
    "door_connection": {"person_dm", "person_contained", "room_job_thread"},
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
        elif route in ("door", "door_connection"):
            case.door = DoorServer(
                name=KEY,
                url="https://records.example.com/mcp",
                issuer="daimon",
                audience=KEY,
                workspaces=frozenset({"discord:guild-1"}),
                agents=("Helper",),
                channel_scoped=False,
                door=DoorSettings(tools=(("read", "read"),)),
            )
        case.credential = credential
        if route == "door_connection":
            case.app = case.build()
            assert case.auth is not None and case.relay is not None
            access = await case.auth.verify_token(case.credential)
            if access is None:
                response_text = "credential_refused"
            else:
                message: dict[str, JsonValue] = {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": "read", "arguments": {}},
                }
                response = await case.relay.answer(
                    KEY,
                    access.claims,
                    message,
                    json.dumps(message).encode(),
                    connection=True,
                )
                response_text = bytes(response.body).decode()
        else:
            response_text = (
                await case.rpc(
                    "tools/call",
                    {"name": "read", "arguments": {}},
                )
            ).text
        sent = bool(
            _calls(case)
            if route == "signed"
            else case.ordinary.calls
            if route == "unsigned"
            else case.door_requests
        )
        observed.append((facts, sent, response_text))
        if not sent:
            assert _calls(case) == []
        if sent and route == "signed":
            assert _calls(case)[-1]["params"] == {"name": "read", "arguments": {}}
            assert case.claims()["room"] == ("dm" if shape == "owner_fire" else "contained")
        if sent and route == "unsigned":
            assert case.ordinary.calls == ["read"]
            assert case.ordinary.tokens == {"Bearer connector-key"}
        if sent and route in ("door", "door_connection"):
            assert case.door_requests[-1].body["method"] == "tools/call"
            assert case.door_requests[-1].body["params"] == {"name": "read", "arguments": {}}
    assert observed[0][1] is (shape in MAIN_SENT[route]), (route, shape, observed)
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


async def test_private_kind_changes_only_the_door_call_log_place(
    db_session_factory: Sessions,
    db_nullpool_engine: AsyncEngine,
) -> None:
    fire = await _fire(db_session_factory)
    logged = CallLog(async_sessionmaker(db_nullpool_engine, expire_on_commit=False), gather_s=0.01)
    for facts in (False, True):
        settings = _settings()
        settings.features["provider_dm_signing"] = "on"
        case = Case(fire.sessions, "gemini", fire.person, settings=settings, calls=logged)
        case.door = DoorServer(
            name=KEY,
            url="https://records.example.com/mcp",
            issuer="daimon",
            audience=KEY,
            workspaces=frozenset({"discord:guild-1"}),
            agents=("Helper",),
            channel_scoped=False,
            door=DoorSettings(tools=(("read", "read"),)),
        )
        case.credential = await _mint(fire, facts=facts)
        await case.rpc("tools/call", {"name": "read", "arguments": {}})
        assert case.door_requests == []
    await logged.close()
    async with async_sessionmaker(db_nullpool_engine)() as db:
        places = (
            (
                await db.execute(
                    text(
                        "SELECT place FROM company_data_calls WHERE tenant_id = :tenant ORDER BY at, id"
                    ),
                    {"tenant": fire.person.tenant_id},
                )
            )
            .scalars()
            .all()
        )
    assert places == [None, "private"]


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
                    private_kind=False,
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
            identity = scene.identity(
                "hosted",
                routine_id=routine,
                execution_id=run.execution_id,
                chat_session_id=str(origin.id),
                token_jti=uuid.UUID(str(access.claims["jti"])),
                token_label=NO_CONFIRMATION_LABEL,
            )
            if declared:
                with pytest.raises(ToolError, match="no connection by that name"):
                    await scene.call("use_tool", READ, identity=identity)
            else:
                assert await scene.call("use_tool", READ, identity=identity) == "ran list_issues"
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
