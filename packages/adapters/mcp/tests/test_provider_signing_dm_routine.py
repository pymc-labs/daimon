"""A provider fire uses the same signed-server DM routine proof as a Claude fire."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import datetime as dt
import json
import uuid
from dataclasses import asdict, dataclass, replace
from typing import cast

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
from daimon.core.config import SignedIdentityServer
from daimon.core.mcp_auth import NO_CONFIRMATION_LABEL
from daimon.core.mcp_identity import (
    RELAY_CLAIM,
    IdentitySigner,
    generate_signing_key,
    parse_relay_claim,
)
from daimon.core.routine_approval import revision_now
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.routines import get_routine
from daimon.core.stores.turn_origins import get_session_origin
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_identity_relay import OWNER, SERVER, _dm_fire, _owner, _Person, _tool_call
from .test_identity_relay_room import _signed
from .test_signed_servers_parity import Case, _provider_token, _settings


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

    refused = await fire.decide(dm_facts=False)
    assert isinstance(refused, NotSent) and refused.reason == "caller_not_proven"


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
        assert refusal.reason == "routine_changed"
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
    decided = await fire.decide(dm_facts=False)
    assert isinstance(decided, NotSent) and decided.reason == "caller_not_proven"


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


async def test_a_write_a_claude_dm_fire_may_send_is_the_only_write_a_hosted_one_may_send(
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
    body = _tool_call()

    async def read_body() -> bytes:
        return body.encode()

    request = SignedRequest("POST", {}, read_body)
    sent: list[httpx.Request] = []

    def handle(upstream: httpx.Request) -> httpx.Response:
        sent.append(upstream)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {}})

    signing = replace(
        fire.signed,
        clients={fire.server.name: httpx.AsyncClient(transport=httpx.MockTransport(handle))},
    )
    allowed = await signing.decide(fire.server, caller, request)
    assert isinstance(allowed, Allowed)
    answer = await signing.send(allowed)
    assert isinstance(answer, httpx.Response) and answer.status_code == 200
    await answer.aclose()
    assert len(sent) == 1
    hosted = {
        key: value
        for key, value in asdict(plain_claims(allowed.who, fire.server)).items()
        if value is not None
    }
    claude, _ = await _signed(fire.sessions, fire.claude_token, fire.server, body)
    assert hosted == claude
    off = await provider_caller(
        fire.sessions,
        fire.turn,
        fire.origin,
        fire.claims,
        now=dt.datetime.now(dt.UTC),
        dm_facts=False,
    )
    refused = await signing.decide(fire.server, off, request)
    assert isinstance(refused, NotSent) and refused.reason == "caller_not_proven"
    assert len(sent) == 1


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
