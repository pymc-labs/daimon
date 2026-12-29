"""A provider fire uses the same signed-server DM routine proof as a Claude fire."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import datetime as dt
import json
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, cast

import httpx
import jwt as pyjwt
import pytest
from daimon.adapters.mcp.auth.verifier import TOKEN_LABEL_CLAIM
from daimon.adapters.mcp.connector_relay import RelayTurn
from daimon.adapters.mcp.identity_relay import (
    Allowed,
    NotSent,
    SignedCaller,
    SignedRequest,
    SignedServers,
)
from daimon.adapters.mcp.provider_signing import SignedRefused, provider_caller
from daimon.core.caller import RoutineFire, plain_claims
from daimon.core.config import DoorServer, DoorSettings, SignedIdentityServer
from daimon.core.mcp_auth import NO_CONFIRMATION_LABEL
from daimon.core.mcp_identity import (
    RELAY_CLAIM,
    IdentitySigner,
    generate_signing_key,
    parse_relay_claim,
)
from daimon.core.provider_routine import routine_scope_thread
from daimon.core.routine_approval import revision_now
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.host_call_cards import list_cards
from daimon.core.stores.routines import get_routine
from daimon.core.stores.turn_origins import get_session_origin
from pydantic import JsonValue
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_identity_relay import OWNER, SERVER, _dm_fire, _owner, _Person, _routine
from .test_identity_relay_room import _CHECKS, CONTAINED, _facts, _signed, _sql
from .test_identity_relay_wake import _continuation
from .test_signed_servers_parity import KEY, Case, _provider_token, _settings


def test_every_receiving_route_uses_the_one_dm_job_classification() -> None:
    root = Path(__file__).parents[1] / "daimon" / "adapters" / "mcp"
    routes = {
        name: ast.parse((root / f"{name}.py").read_text())
        for name in ("connector_relay", "door_sender", "provider_signing")
    }
    raw: list[tuple[str, str]] = []
    for module, tree in routes.items():
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            if any(
                isinstance(child, ast.Constant) and child.value == "dm_routine"
                for child in ast.walk(node)
            ):
                raw.append((module, node.name))
    assert raw == [("provider_signing", "classify_provider_dm_job")]
    relay = routes["connector_relay"]
    answer = next(
        node
        for node in ast.walk(relay)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "answer"
    )
    assert any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "classify_provider_dm_job"
        for node in ast.walk(answer)
    )
    sender = routes["door_sender"]
    assert any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "answer"
        for node in ast.walk(sender)
    )


@dataclass
class Fire:
    sessions: async_sessionmaker[AsyncSession]
    person: _Person
    routine_id: uuid.UUID
    claude_token: str
    turn: RelayTurn
    origin: TurnOriginRow
    claims: dict[str, object]
    server: SignedIdentityServer
    signed: SignedServers

    async def decide(self, *, dm_facts: bool = True) -> Allowed | NotSent:
        caller = await provider_caller(
            self.sessions,
            self.turn,
            self.origin,
            self.claims,
            now=dt.datetime.now(dt.UTC),
            dm_facts=dm_facts,
        )

        async def read_body() -> bytes:
            return json.dumps(
                {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
            ).encode()

        return await self.signed.decide(self.server, caller, SignedRequest("POST", {}, read_body))

    async def sql(self, statement: str) -> None:
        async with self.sessions.begin() as db:
            await db.execute(text(statement))


async def _fire(sessions: async_sessionmaker[AsyncSession]) -> Fire:
    person = await _owner(sessions)
    routine_id, claude_token, _ = await _dm_fire(sessions, person)
    relay = parse_relay_claim(
        pyjwt.decode(claude_token, options={"verify_signature": False})[RELAY_CLAIM]
    )
    now = dt.datetime.now(dt.UTC)
    async with sessions() as db, db.begin():
        row = await get_routine(db, routine_id, tenant_id=person.tenant_id)
        assert row is not None and relay.execution is not None
        await db.execute(
            text("UPDATE lead_intake_executions SET routine_revision = :revision WHERE id = :id"),
            {"revision": await revision_now(db, row), "id": relay.execution},
        )
        origin = await get_session_origin(
            db,
            tenant_id=person.tenant_id,
            account_id=person.account_id,
            platform="discord",
            chat_session_id="g-dm",
            now=now,
        )
    assert origin is not None
    assert relay.execution is not None and relay.revision is not None
    turn = RelayTurn(
        tenant_id=person.tenant_id,
        account_id=person.account_id,
        agent_id=person.agent_id,
        chat_session_id="g-dm",
        platform="discord",
        external_id="guild-1",
        requester_account_id=None,
        held=False,
        confirmed_call_id=None,
        token_jti=uuid.uuid4(),
        execution_id=relay.execution,
    )
    claims: dict[str, object] = {
        TOKEN_LABEL_CLAIM: NO_CONFIRMATION_LABEL,
        "platform": "discord",
        "external_id": "guild-1",
        "platform_user_id": OWNER,
        "routine_id": str(routine_id),
        "execution_id": str(relay.execution),
        "dm_routine": {"owner": OWNER, "channel": "555", "revision": relay.revision},
    }
    server = SERVER.model_copy(update={"agents": (origin.responder_name, "Agent A")})
    signed = SignedServers(
        servers={server.name: server},
        sessionmaker=sessions,
        tokens=IdentitySigner(generate_signing_key(), door_names=frozenset()),
        clients={server.name: httpx.AsyncClient()},
        clock=lambda: dt.datetime.now(dt.UTC),
    )
    return Fire(sessions, person, routine_id, claude_token, turn, origin, claims, server, signed)


async def _route(fire: Fire) -> Case:
    settings = _settings()
    settings.features["provider_dm_signing"] = "on"
    case = Case(fire.sessions, "gemini", fire.person, server=fire.server, settings=settings)
    case.credential = await _provider_token(
        fire.sessions,
        fire.person,
        "gemini",
        grant="g-dm",
        routine_id=str(fire.routine_id),
        execution_id=str(fire.turn.execution_id),
        dm_routine=fire.claims["dm_routine"],
        session_kind="private",
    )
    return case


async def test_dm_facts_cannot_become_a_live_company_data_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    fire = await _fire(db_session_factory)
    await fire.sql(
        "UPDATE turn_origins SET chat_session_id = '" + str(fire.origin.id) + "', "
        "human_invocation = true, attended = true, platform_message_id = 'm-1', "
        "platform_channel_id = '555'"
    )
    case = await _route(fire)
    case.door = DoorServer(
        name=KEY, url="https://records.example.com/mcp", issuer="daimon", audience=KEY,
        workspaces=frozenset({"discord:guild-1"}), agents=("Helper",), channel_scoped=False,
        door=DoorSettings(tools=(("read", "read"),)),
    )  # fmt: skip
    case.credential = await _provider_token(
        fire.sessions, fire.person, "gemini", grant=str(fire.origin.id),
        routine_id=str(fire.routine_id), execution_id=str(fire.turn.execution_id),
        dm_routine=fire.claims["dm_routine"], session_kind="private",
    )  # fmt: skip
    await case.rpc("tools/list")
    assert case.door_requests == [], "a DM-job credential cannot become a live person's read"


@pytest.mark.parametrize("route", ["signed", "declared", "connection"])
@pytest.mark.parametrize(
    "shape",
    [
        "dm_fire",
        "person_dm",
        "person_contained",
        "room_job_thread",
        "thread_wake",
        "foreign_sender",
        "without_facts",
        "non_carded",
        "without_routine",
        "switch_off",
        "malformed_facts",
    ],
)
async def test_receiving_route_by_credential_and_origin(
    db_session_factory: async_sessionmaker[AsyncSession], route: str, shape: str
) -> None:
    """Every entry is a registered credential and a real origin/fire (33 route cases)."""
    fire = await _fire(db_session_factory)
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
    elif shape == "thread_wake":
        await fire.sql("UPDATE turn_origins SET chat_session_id = 'old-grant'")
        await _continuation(
            fire.sessions,
            fire.person,
            reason="timer",
            thread="thr-1",
            parent="chan-1",
            grant="g-dm",
        )
        await fire.sql(f"UPDATE task_continuations SET requester_external_user_id = '{OWNER}'")
        await _facts(fire.sessions, fire.person, {"chan-1": CONTAINED})
    elif shape == "foreign_sender":
        await fire.sql("UPDATE turn_origins SET sender_foreign = true")

    case = await _route(fire)
    if route != "signed":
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
    token_claims: dict[str, Any] = {
        "routine_id": str(fire.routine_id),
        "execution_id": str(fire.turn.execution_id),
        "dm_routine": fire.claims["dm_routine"],
        "session_kind": "private",
    }
    if shape == "room_job_thread":
        room_routine = await _routine(
            fire.sessions,
            fire.person,
            owner=OWNER,
            destination_kind="channel",
            destination_id="chan-1",
        )
        execution = uuid.uuid4()
        async with fire.sessions.begin() as session:
            row = await get_routine(session, room_routine, tenant_id=fire.person.tenant_id)
            assert row is not None
            await session.execute(
                text(
                    "INSERT INTO lead_intake_executions "
                    "(tenant_id, id, routine_id, expires_at, routine_revision) "
                    "VALUES (:tenant, :id, :routine, now() + interval '5 minutes', :revision)"
                ),
                {
                    "tenant": fire.person.tenant_id,
                    "id": execution,
                    "routine": room_routine,
                    "revision": await revision_now(session, row),
                },
            )
            await session.execute(
                text(
                    "UPDATE turn_origins SET thread_id = :thread, "
                    "platform_channel_id = :thread, chat_session_id = :grant "
                    "WHERE id = :origin"
                ),
                {
                    "thread": routine_scope_thread(room_routine),
                    "grant": str(fire.origin.id),
                    "origin": fire.origin.id,
                },
            )
        token_claims["routine_id"] = str(room_routine)
        token_claims["execution_id"] = str(execution)
    elif shape == "without_facts":
        del token_claims["dm_routine"]
        del token_claims["session_kind"]
    elif shape == "without_routine":
        del token_claims["routine_id"]
    elif shape == "malformed_facts":
        token_claims["dm_routine"] = {"owner": OWNER, "channel": "555"}
    if shape == "switch_off":
        assert case.settings is not None
        case.settings.features["provider_dm_signing"] = "off"
    provider = "selfhosted" if shape == "non_carded" else "gemini"
    case.provider = provider
    grant = str(fire.origin.id) if shape == "room_job_thread" else "g-dm"
    case.credential = await _provider_token(
        fire.sessions, fire.person, provider, grant=grant, **token_claims
    )
    result_text: str | None = None
    method = "tools/list" if route == "signed" else "tools/call"
    params: dict[str, JsonValue] = (
        {}
        if route == "signed"
        else {
            "name": "read",
            "arguments": {},
        }
    )
    if route == "connection":
        case.app = case.build()
        assert case.auth is not None and case.relay is not None
        access = await case.auth.verify_token(case.credential)
        if access is not None:
            message: dict[str, JsonValue] = {
                "jsonrpc": "2.0",
                "id": 1,
                "method": method,
                "params": params,
            }
            result = await case.relay.answer(
                KEY, access.claims, message, json.dumps(message).encode(), connection=True
            )
            result_text = bytes(result.body).decode()
    else:
        result_text = (await case.rpc(method, params)).text
    allowed = route == "signed" and shape == "dm_fire"
    assert bool(case.upstream.requests) == allowed, (route, shape, case.refusals())
    assert case.door_requests == [], (route, shape)
    if route != "signed" and shape in {
        "dm_fire",
        "person_dm",
        "person_contained",
        "room_job_thread",
        "thread_wake",
        "foreign_sender",
    }:
        assert result_text is not None
        assert "This job can't read company data here yet." in result_text, (
            route,
            shape,
            result_text,
        )


@pytest.mark.parametrize("place", ["dm", "contained_room"])
async def test_dm_facts_never_verify_a_persons_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
    place: str,
) -> None:
    fire = await _fire(db_session_factory)
    case = await _route(fire)
    if place == "dm":
        await fire.sql(
            "UPDATE turn_origins SET human_invocation = true, attended = true, "
            "platform_channel_id = '555', platform_message_id = 'm-1'"
        )
    else:
        await fire.sql(
            "UPDATE turn_origins SET human_invocation = true, attended = true, "
            "parent_channel_id = 'chan-1', thread_id = 'thr-1', "
            "platform_channel_id = 'thr-1', platform_message_id = 'm-1'"
        )
        await _facts(fire.sessions, fire.person, {"chan-1": CONTAINED})
    await case.rpc("tools/list")
    assert case.upstream.requests == [], "a job credential cannot become a person's turn"
    assert "caller_not_proven" in case.refusals()


@pytest.mark.parametrize("reason", ["timer", "watch_report", "task_handoff"])
@pytest.mark.parametrize("contained", [False, True])
async def test_dm_facts_never_verify_a_thread_wake(
    db_session_factory: async_sessionmaker[AsyncSession],
    reason: str,
    contained: bool,
) -> None:
    fire = await _fire(db_session_factory)
    case = await _route(fire)
    await fire.sql("UPDATE turn_origins SET chat_session_id = 'old-grant'")
    await _continuation(
        fire.sessions,
        fire.person,
        reason=reason,
        thread="thr-1",
        parent="chan-1",
        grant="g-dm",
    )
    await fire.sql(f"UPDATE task_continuations SET requester_external_user_id = '{OWNER}'")
    if contained:
        await _facts(fire.sessions, fire.person, {"chan-1": CONTAINED})
    await case.rpc("tools/list")
    assert case.upstream.requests == [], "a job credential cannot become a queued wake"
    assert "caller_not_proven" in case.refusals()


async def test_a_non_carded_turn_cannot_use_dm_facts(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    fire = await _fire(db_session_factory)
    settings = _settings()
    settings.features["provider_dm_signing"] = "on"
    case = Case(fire.sessions, "selfhosted", fire.person, server=fire.server, settings=settings)
    case.credential = await _provider_token(
        fire.sessions,
        fire.person,
        "selfhosted",
        grant="g-dm",
        routine_id=str(fire.routine_id),
        execution_id=str(fire.turn.execution_id),
        dm_routine=fire.claims["dm_routine"],
        session_kind="private",
    )
    await case.rpc("tools/list")
    assert case.upstream.requests == []
    assert "routine_malformed" in case.refusals()


@pytest.mark.parametrize("check", _CHECKS)
async def test_every_claude_dm_refusal_row_sends_nothing_from_a_hosted_fire(
    db_session_factory: async_sessionmaker[AsyncSession],
    check: str,
) -> None:
    fire = await _fire(db_session_factory)
    case = await _route(fire)
    other = await _routine(fire.sessions, fire.person, destination_kind="dm", owner=OWNER)
    await _sql(
        fire.sessions,
        _CHECKS[check],
        routine=fire.routine_id,
        other=other,
        parent=uuid.uuid4(),
        account=fire.person.account_id,
    )
    await case.rpc("tools/list")
    assert case.upstream.requests == [], f"{check}: nothing reaches the signed server"
    assert "caller_not_proven" in case.refusals(), check


async def test_a_hosted_dm_fire_signs_what_a_claude_dm_fire_signs(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    fire = await _fire(db_session_factory)
    caller = await provider_caller(
        fire.sessions,
        fire.turn,
        fire.origin,
        fire.claims,
        now=dt.datetime.now(dt.UTC),
        dm_facts=True,
    )
    binding = caller.source.binding
    dm_facts = fire.claims["dm_routine"]
    assert isinstance(dm_facts, dict)
    assert binding.owner == OWNER
    assert binding.destination == "dm::"
    assert binding.revision == dm_facts["revision"]
    assert binding.dm_channel == "555"
    assert caller.provider_turn is not None
    assert caller.provider_turn.origin == fire.origin and caller.provider_turn.granted
    decided = await fire.decide()
    assert isinstance(decided, Allowed), getattr(decided, "reason", None)
    assert isinstance(decided.who.origin, RoutineFire)
    assert decided.who.legacy.room == "dm"
    hosted = {
        key: value
        for key, value in asdict(plain_claims(decided.who, fire.server)).items()
        if value is not None
    }
    claude, _ = await _signed(fire.sessions, fire.claude_token, fire.server)
    assert hosted == claude

    with pytest.raises(SignedRefused, match="caller_not_proven"):
        await fire.decide(dm_facts=False)


@pytest.mark.parametrize(
    "change",
    [
        "schedule",
        "pause",
        "pause_resume",
        "prompt",
        "edit_revert",
        "owner",
        "destination",
        "agent",
        "fire_over",
    ],
)
async def test_each_row_of_the_next_call_table_at_a_signed_server(
    db_session_factory: async_sessionmaker[AsyncSession],
    change: str,
) -> None:
    fire = await _fire(db_session_factory)
    assert isinstance(await fire.decide(), Allowed)
    statements = {
        "schedule": "UPDATE routines SET cron_expr = '0 10 * * *', updated_at = now() + interval '1 second'",
        "pause": "UPDATE routines SET enabled = false",
        "pause_resume": "UPDATE routines SET enabled = false; UPDATE routines SET enabled = true, updated_at = now() + interval '1 second'",
        "prompt": "UPDATE routines SET trigger_message = 'changed'",
        "edit_revert": "UPDATE routines SET trigger_message = 'changed'; UPDATE routines SET trigger_message = 'go', updated_at = now() + interval '1 second'",
        "owner": "UPDATE routines SET created_by_user_id = 'another', destination_id = 'another'",
        "destination": "UPDATE routines SET destination_kind = 'channel', destination_id = 'another'",
        "agent": "UPDATE routines SET agent_id = 'another'",
        "fire_over": "UPDATE lead_intake_executions SET expires_at = now() - interval '1 second'",
    }
    for statement in statements[change].split("; "):
        await fire.sql(statement)
    try:
        decided = await fire.decide()
    except SignedRefused as refusal:
        assert refusal.reason == "caller_not_proven"
    else:
        assert isinstance(decided, NotSent) and decided.reason == "caller_not_proven"


async def test_the_hash_is_not_accepted_where_the_iso_time_is_read(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    fire = await _fire(db_session_factory)
    original = fire.claims["dm_routine"]
    assert isinstance(original, dict)
    facts = dict(cast("dict[str, str]", original))
    async with fire.sessions() as db:
        row = await get_routine(db, fire.routine_id, tenant_id=fire.person.tenant_id)
        assert row is not None
        facts["revision"] = await revision_now(db, row)
    fire.claims["dm_routine"] = facts
    with pytest.raises(SignedRefused, match="routine_malformed"):
        await fire.decide()


async def test_another_iso_time_does_not_name_the_dm_fire(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    fire = await _fire(db_session_factory)
    original = fire.claims["dm_routine"]
    assert isinstance(original, dict)
    facts = dict(cast("dict[str, str]", original))
    facts["revision"] = dt.datetime.now(dt.UTC).isoformat()
    fire.claims["dm_routine"] = facts
    decided = await fire.decide()
    assert isinstance(decided, NotSent) and decided.reason == "caller_not_proven"


@pytest.mark.parametrize("change", ["watch", "timer", "person", "helper"])
async def test_a_timer_or_a_watch_in_a_dm_signs_no_routine(
    db_session_factory: async_sessionmaker[AsyncSession],
    change: str,
) -> None:
    fire = await _fire(db_session_factory)
    changes = {
        "watch": {"own_dm_reach": False},
        "timer": {"own_dm_reach": False},
        "person": {"attended": True},
        "helper": {"helper_of": uuid.uuid4()},
    }
    fire.origin = fire.origin.model_copy(update=changes[change])
    decided = await fire.decide()
    assert isinstance(decided, NotSent) and decided.reason == "caller_not_proven"


@pytest.mark.parametrize(
    "facts",
    [
        {"owner": OWNER, "channel": "555"},
        {"owner": OWNER, "channel": "not-a-channel", "revision": "2026-12-29T00:00:00+00:00"},
        {"owner": OWNER, "channel": "555", "revision": "not-a-date"},
    ],
)
async def test_malformed_or_partial_dm_facts_are_refused_whole(
    db_session_factory: async_sessionmaker[AsyncSession],
    facts: dict[str, str],
) -> None:
    fire = await _fire(db_session_factory)
    fire.claims["dm_routine"] = facts
    with pytest.raises(SignedRefused, match="routine_malformed"):
        await fire.decide()


@pytest.mark.parametrize("shape", ["dm_fire", "timer", "watch", "person", "helper"])
async def test_feature_off_keeps_every_provider_caller_shape_refused(
    db_session_factory: async_sessionmaker[AsyncSession],
    shape: str,
) -> None:
    fire = await _fire(db_session_factory)
    if shape in ("timer", "watch"):
        fire.origin = fire.origin.model_copy(update={"own_dm_reach": False})
    elif shape == "person":
        fire.origin = fire.origin.model_copy(update={"attended": True})
    elif shape == "helper":
        fire.origin = fire.origin.model_copy(update={"helper_of": uuid.uuid4()})
    with pytest.raises(SignedRefused, match="caller_not_proven"):
        await fire.decide(dm_facts=False)


async def test_a_claude_binding_without_a_session_key_is_still_refused_as_a_dm_routine(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    fire = await _fire(db_session_factory)
    hosted = await provider_caller(
        fire.sessions,
        fire.turn,
        fire.origin,
        fire.claims,
        now=dt.datetime.now(dt.UTC),
        dm_facts=True,
    )
    claude = SignedCaller(hosted.source)

    async def read_body() -> bytes:
        return json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
        ).encode()

    decided = await fire.signed.decide(fire.server, claude, SignedRequest("POST", {}, read_body))
    assert isinstance(decided, Allowed)
    assert not isinstance(decided.who.origin, RoutineFire)


@pytest.mark.parametrize("policy", ["allow", "ask", "disabled", "denied"])
async def test_a_write_a_claude_dm_fire_may_send_is_the_only_write_a_hosted_one_may_send(
    db_session_factory: async_sessionmaker[AsyncSession],
    policy: str,
) -> None:
    fire = await _fire(db_session_factory)
    case = await _route(fire)
    case.connector_permissions = {
        "read": "auto",
        "write": "ask" if policy == "ask" else "disabled" if policy == "disabled" else "auto",
    }
    assert case.settings is not None
    case.settings.tool_safety = case.settings.tool_safety.model_copy(
        update={
            "enabled": True,
            "unattended_writes": (f"{KEY}/write",),
            "denied": (f"{KEY}/write",) if policy == "denied" else (),
        }
    )
    answer = await case.rpc("tools/call", {"name": "write", "arguments": {}})
    if policy == "allow":
        assert answer.status_code == 200 and "company data" in answer.text
        assert case.upstream.methods().count("tools/call") == 1
        body = json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "write", "arguments": {}},
            }
        )
        claude, claude_body = await _signed(fire.sessions, fire.claude_token, fire.server, body)
        assert case.claims() == claude
        hosted_call = json.loads(case.upstream.requests[-1].content)
        first_provider_call = json.loads(claude_body)
        assert hosted_call["method"] == first_provider_call["method"] == "tools/call"
        assert hosted_call["params"] == first_provider_call["params"]
    else:
        assert "company data" not in answer.text
        assert case.upstream.requests == [], f"{policy}: no request reaches the server"
        async with fire.sessions() as db:
            assert await list_cards(db, tenant_id=fire.person.tenant_id) == []


async def test_switching_off_stops_a_running_fire_at_its_next_request(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    fire = await _fire(db_session_factory)
    settings = _settings()
    settings.features["provider_dm_signing"] = "on"
    case = Case(db_session_factory, "gemini", fire.person, server=fire.server, settings=settings)
    case.credential = await _provider_token(
        fire.sessions,
        fire.person,
        "gemini",
        grant="g-dm",
        routine_id=str(fire.routine_id),
        execution_id=str(fire.turn.execution_id),
        dm_routine=fire.claims["dm_routine"],
        session_kind="private",
    )
    assert (await case.rpc("tools/list")).status_code == 200
    assert case.upstream.requests
    assert case.claims()["routine"] == str(fire.routine_id)
    assert case.claims()["sub"] == f"discord:{OWNER}"
    sent = len(case.upstream.requests)
    settings.features["provider_dm_signing"] = "off"
    assert (await case.rpc("tools/list")).status_code in (401, 403)
    assert len(case.upstream.requests) == sent
