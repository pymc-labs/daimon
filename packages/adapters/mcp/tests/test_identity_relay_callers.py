"""The relay reads who a call comes from (`daimon.core.caller`) and signs it by one table,
the one in `caller_claims`'s docstring, which a test here reads.

Each caller below is signed and stamped here in full, for every kind of server: each
signed server gets exactly what one with every former claim setting on got, whatever
else the deployment lists, and a bearer server gets no signed claims. A workflow's agent
step is in `test_identity_relay_workflow`. Two cases move the clock while a call
is checked: a routine's fire is judged at the time its row is read, every other check at
the time the relay reads once the session's turn is found. The requester stamp reads the routine again,
and the wait for a turn not written yet pauses before each look after the first.
"""

# pyright: reportPrivateUsage=false, reportPrivateImportUsage=false

from __future__ import annotations

import asyncio
import dataclasses
import datetime as dt
import inspect
import json
import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from pathlib import Path
from typing import cast, get_args
from unittest.mock import patch

import httpx
import jwt as pyjwt
import pytest
import structlog
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from daimon.adapters.mcp import identity_relay as relay_module
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.identity_relay import TurnWait, _relay_reads
from daimon.core import place_decision
from daimon.core.agent_chat_requester import EarlierTurn, record_driver
from daimon.core.audience_facts import RoomFacts
from daimon.core.caller import (
    AgentChat,
    AuthenticatedSource,
    Chat,
    FallbackTurn,
    FollowUp,
    FollowUpReason,
    LateDriver,
    LateRoutine,
    LateStep,
    LegacyAttribution,
    LegacyOnly,
    Pending,
    RoutineFire,
    SessionTurn,
    Unknown,
    WatchReport,
    WatchReportReason,
    WorkflowStep,
    plain_claims,
    requester,
    turn_of,
    verify,
)
from daimon.core.config import McpIdentitySettings, SignedIdentityServer
from daimon.core.lead_intake_execution import lane_grant
from daimon.core.mcp_identity import (
    RELAY_CLAIM,
    IdentityClaims,
    IdentitySigner,
    RelayBinding,
    SigningKey,
    caller_claims,
    generate_signing_key,
    parse_relay_claim,
    read_request_body,
    routine_destination_key,
)
from daimon.core.stores import lead_intake, watches
from daimon.core.stores.audience_facts import StoredRoom
from daimon.core.stores.domain import ContinuationReason, Role, TurnOriginRow, helper_thread_key
from daimon.core.stores.routines import get_routine
from daimon.core.stores.session_settle_state import SessionProvenance
from daimon.core.stores.turn_origins import bind_origin_session, create_origin
from daimon.testing.db import statements
from daimon.testing.wire import compare_wire
from pydantic import SecretStr
from sqlalchemy import event
from sqlalchemy import text as sql_text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session

from .test_identity_relay import (
    _BEARERS,
    _LIST,
    BEARER_KEY,
    BEARER_SERVER,
    OWNER,
    SECRET,
    SERVER,
    SLOW,
    WAKE_SERVER,
    _agent_chat,
    _chat_session,
    _dm_fire,
    _Listing,
    _owner,
    _Person,
    _person,
    _post,
    _relay,
    _routine,
    _token,
    _tool_call,
    _Upstream,
)
from .test_identity_relay_room import NARROW, TEAM, _facts, _routine_token
from .test_identity_relay_wake import (
    NEW_THREAD,
    REPORT_PARENT,
    _continuation,
    _fired,
    _report_turn,
    _sql,
)
from .test_identity_relay_workflow import _person as _workflow_person
from .test_identity_relay_workflow import _running as _workflow_running

Sessions = async_sessionmaker[AsyncSession]
#: The four per-server claim settings a deploy file may still carry.
OLD_KEYS = ("routine_claims", "wake_claims", "dm_routine_claims", "agent_chat_claims")
#: A signed server that also stamps the requester.
ALL = SERVER.model_copy(update={"requester_meta": True})
#: The same server read from a deploy file that still turns every former claim setting off.
(OLD_KEYS_OFF,) = McpIdentitySettings.model_validate(
    {"servers": [{**ALL.model_dump(), **dict.fromkeys(OLD_KEYS, False)}]}
).servers
#: Entries a deployment may list beside the server called: one read from a deploy file that
#: still turns every former claim setting on, and a bearer server.
(KEPT_OLD_KEYS,) = McpIdentitySettings.model_validate(
    {
        "servers": [
            {
                **SERVER.model_dump(),
                "name": "records",
                "url": "https://records.example.com/mcp",
                "audience": "https://records.example.com",
                **dict.fromkeys(OLD_KEYS, True),
            }
        ]
    }
).servers
OTHER_BEARER = BEARER_SERVER.model_copy(
    update={"name": "internal", "url": "https://internal.example.com/mcp"}
)
#: Every kind of server a deployment may list.
_SERVERS: dict[str, SignedIdentityServer] = {
    "signed, stamping the requester": ALL,
    "signed, from a deploy file with the old settings off": OLD_KEYS_OFF,
    "signed, not stamping": SERVER,
    "bearer, stamping the requester": BEARER_SERVER,
    "bearer, stamping with a wake link": WAKE_SERVER,
    "bearer, not stamping": BEARER_SERVER.model_copy(update={"requester_meta": False}),
}
#: The timer's thread under `chan-1`.
TIMER_THREAD = "chan-1-thr"
#: A person's DM channel with Daimon, as Discord names it.
DM_CHANNEL = "777"


@pytest.fixture(autouse=True)
def watches_on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")


@pytest.fixture
def fixed_row_ids(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Give every row in the recorded journeys a stable synthetic UUID."""
    next_id = iter(uuid.UUID(int=n) for n in range(1, 10000))

    def new_id() -> uuid.UUID:
        return next(next_id)

    monkeypatch.setattr(uuid, "uuid4", new_id)
    monkeypatch.setattr(lead_intake, "uuid4", new_id)

    def set_ids(session: Session, *_: object) -> None:
        for row in session.new:
            if hasattr(row, "id") and row.id is None:
                row.id = new_id()

    event.listen(Session, "before_flush", set_ids)
    yield
    event.remove(Session, "before_flush", set_ids)


@dataclasses.dataclass(frozen=True)
class _Journey:
    person: _Person
    token: str


async def _persons_turn(factory: Sessions) -> _Journey:
    """A person's own turn in `chan-1`, started by their message, holding the session's
    grant."""
    person = await _person(factory)
    token, _ = await _chat_session(factory, person, "chan-1", grant="g-1", channel="chan-1")
    return _Journey(person, token)


async def _grantless_turn(factory: Sessions) -> _Journey:
    """The same turn on a session with no grant: found as its thread's one running turn."""
    person = await _person(factory)
    token, _ = await _chat_session(factory, person, "chan-1", channel="chan-1")
    return _Journey(person, token)


async def _helper(factory: Sessions, *, thread: str, channel: str) -> _Journey:
    """A turn another agent asked for in `thread`, holding its own session's grant. It
    takes the asking person's admission, so a person invoked it, and like the asking turn's
    its record names `channel`, without the asking message."""
    person = await _person(factory)
    token, _ = await _chat_session(
        factory, person, helper_thread_key(thread, "agent_a"), turn=False, grant="g-help"
    )
    now = dt.datetime.now(dt.UTC)
    async with factory() as db, db.begin():
        origin = await create_origin(
            db, tenant_id=person.tenant_id, account_id=person.account_id, platform="discord",
            parent_channel_id=channel, thread_id=thread, responder_ma_agent_id="agent_a",
            responder_name="Helper", configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER,
            expires_at=now + dt.timedelta(hours=1), now=now, sender_foreign=False,
            shared_channel=False, platform_channel_id=channel, helper_of=uuid.uuid4(),
        )  # fmt: skip
        await bind_origin_session(
            db, origin_id=origin.id, chat_session_id="g-help", human_invocation=True
        )
    return _Journey(person, token)


async def _helper_turn(factory: Sessions) -> _Journey:
    """A helper answering in `chan-1`."""
    return await _helper(factory, thread="chan-1", channel="chan-1")


async def _dm_helper_turn(factory: Sessions) -> _Journey:
    """A helper answering a person's ordinary DM, in its scope, with the DM's channel."""
    return await _helper(factory, thread="dm:asked", channel=DM_CHANNEL)


async def _timer(factory: Sessions) -> _Journey:
    """A timer's turn running in its thread under `chan-1`."""
    person = await _person(factory)
    token = await _continuation(factory, person, thread=TIMER_THREAD, parent="chan-1")
    return _Journey(person, token)


async def _watch_firing(factory: Sessions) -> _Journey:
    """A watch's firing running in the watch's own thread under `chan-1`."""
    person = await _person(factory)
    token = await _continuation(
        factory, person, reason="watch_fired", thread=TIMER_THREAD, parent="chan-1"
    )
    return _Journey(person, token)


async def _report_in_new_thread(factory: Sessions) -> _Journey:
    """A watch's report running in the new thread its firing made."""
    person = await _person(factory)
    _, key = await _fired(factory, person, "new_thread")
    return _Journey(person, await _report_turn(factory, person, key, dm=False))


async def _report_in_dm(factory: Sessions) -> _Journey:
    """A watch's report running in its owner's DM."""
    person = await _person(factory)
    _, key = await _fired(factory, person, "dm")
    return _Journey(person, await _report_turn(factory, person, key, dm=True))


async def _channel_routine(factory: Sessions) -> _Journey:
    """A live fire of a routine posting to `chan-1`."""
    person = await _person(factory)
    routine_id = await _routine(
        factory, person, destination_kind="channel", destination_id="chan-1", name="Digest"
    )
    async with factory() as db:
        row = await get_routine(db, routine_id, tenant_id=person.tenant_id)
    assert row is not None, "the routine was just made"
    token = await _routine_token(
        factory, person, routine_id, owner="user-1", destination=routine_destination_key(row)
    )
    return _Journey(person, token)


async def _dm_routine(factory: Sessions) -> _Journey:
    """A live fire of the owner's DM routine, its turn in a fresh DM scope."""
    person = await _owner(factory)
    _, token, _ = await _dm_fire(factory, person)
    return _Journey(person, token)


async def _signed_in_chat(factory: Sessions) -> _Journey:
    """An agent chat a person signed in to the hub drives, on a conversation with no channel."""
    person = await _person(factory)
    return _Journey(person, await _agent_chat(factory, person, signed_in=True))


async def _channel_chat(factory: Sessions) -> _Journey:
    """The same agent chat on a conversation that carries a channel."""
    person = await _person(factory)
    return _Journey(person, await _agent_chat(factory, person, signed_in=True, channel_id="chan-1"))


_JOURNEYS: dict[str, Callable[[Sessions], Awaitable[_Journey]]] = {
    "person's turn": _persons_turn,
    "turn with no grant": _grantless_turn,
    "helper's turn": _helper_turn,
    "helper's turn in a DM": _dm_helper_turn,
    "timer": _timer,
    "watch firing in its own thread": _watch_firing,
    "watch report in its new thread": _report_in_new_thread,
    "watch report in its owner's DM": _report_in_dm,
    "channel routine": _channel_routine,
    "DM routine": _dm_routine,
    "agent chat": _signed_in_chat,
    "agent chat in a channel": _channel_chat,
}
_ROOMS: dict[str, RoomFacts | StoredRoom] = {
    "chan-1": TEAM,
    TIMER_THREAD: NARROW,
    REPORT_PARENT: TEAM,
    NEW_THREAD: NARROW,
}


async def _world(factory: Sessions, journey: str) -> _Journey:
    built = await _JOURNEYS[journey](factory)
    await _facts(factory, built.person, _ROOMS)
    return built


class _AfterSigning:
    """The relay's sessions and signer for one call: once the call's token is signed,
    `change` is committed before the relay opens its next session."""

    def __init__(self, factory: Sessions, change: str) -> None:
        self._factory, self._change, self._armed = factory, change, False

    def signer(self, key: SigningKey) -> IdentitySigner:
        armed = self

        class Signer(IdentitySigner):
            def token(self, claims: IdentityClaims, *, now: dt.datetime) -> str:
                with patch.object(uuid, "uuid4", return_value=uuid.UUID(hex=_PINNED_ID)):
                    signed = super().token(claims, now=now)
                armed._armed = True
                return signed

        return Signer(key, door_names=frozenset())

    def sessions(self) -> AbstractAsyncContextManager[AsyncSession]:
        if not self._armed:
            return self._factory()
        self._armed = False
        return self._changed_first()

    @asynccontextmanager
    async def _changed_first(self) -> AsyncIterator[AsyncSession]:
        await _sql(self._factory, self._change)
        async with self._factory() as session:
            yield session


@dataclasses.dataclass(frozen=True)
class _Sent:
    status: int
    claims: dict[str, object]
    meta: dict[str, object]


_PINNED_KEY = Ed25519PrivateKey.from_private_bytes(b"\x01" * 32)
_PINNED_ID = "0123456789abcdef0123456789abcdef"
_FIXED_NOW = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
_WAKE_TOKEN = "synthetic_callback_token"
_WAKE_ELIGIBLE = {"person's turn", "turn with no grant"}


class _PinnedSigner(IdentitySigner):
    def token(self, claims: IdentityClaims, *, now: dt.datetime) -> str:
        # Pin only randomness; keep the real signer on the request path.
        with patch.object(uuid, "uuid4", return_value=uuid.UUID(hex=_PINNED_ID)):
            return super().token(claims, now=now)


class _WireUpstream(_Upstream):
    def handle(self, request: httpx.Request) -> httpx.Response:
        response = super().handle(request)
        response.headers["MCP-Protocol-Version"] = "reply-revision-1"
        response.headers["Cache-Control"] = "private, max-age=7"
        return response


_WIRE = {
    record["case"]: record
    for record in (
        json.loads(line)
        for line in (Path(__file__).with_name("identity_relay_wire.jsonl")).read_text().splitlines()
    )
}
_METHOD_WIRE = {
    record["case"]: record
    for record in (
        json.loads(line)
        for line in Path(__file__)
        .with_name("identity_relay_methods_wire.jsonl")
        .read_text()
        .splitlines()
    )
}
_SPECIAL_WIRE = {
    record["case"]: record
    for record in (
        json.loads(line)
        for line in Path(__file__)
        .with_name("identity_relay_special_wire.jsonl")
        .read_text()
        .splitlines()
    )
}


_SQL = json.loads(Path(__file__).with_name("identity_relay_sql.json").read_text())
_WATCH_ROW = json.loads(Path(__file__).with_name("identity_relay_watch_row.json").read_text())
_WATCH_ROW_GRANTLESS = json.loads(
    Path(__file__).with_name("identity_relay_watch_row_grantless.json").read_text()
)
_WATCH_ROW_ENDED = json.loads(
    Path(__file__).with_name("identity_relay_watch_row_ended.json").read_text()
)


async def _send(
    factory: Sessions,
    journey: _Journey,
    server: SignedIdentityServer,
    *,
    clock: Callable[[], dt.datetime],
    signed: _AfterSigning | None = None,
    beside: tuple[SignedIdentityServer, ...] = (),
    receiver: Callable[[SigningKey], _Upstream] = lambda _: _WireUpstream(),
    wire_case: str,
    check_watch_count: bool = False,
    wake_expected: bool = False,
) -> _Sent:
    """One tool call through the relay, to `server` answered by `receiver`, in a deployment
    that also lists `beside`: its status, the claims it signed and the requester fields it
    forwarded. The rest of the body must arrive as sent, and the token's own id is checked
    and left out. With `signed`, the relay reads and signs through it."""
    key = _PINNED_KEY
    upstream = receiver(key)
    bearers = {**_BEARERS, **{s.name: SecretStr("k-2") for s in beside if s.auth == "bearer"}}
    wake_patch = (
        patch.object(watches, "new_callback_token", return_value=_WAKE_TOKEN)
        if server.wake_tools
        else nullcontext()
    )
    bind = factory.kw["bind"]
    engine = bind.engine if isinstance(bind, AsyncConnection) else bind
    # The SQL reference records the shipped statement limit without waiting it out.
    with (
        statements(engine) as seen,
        wake_patch,
        patch.object(place_decision, "SWITCH_STATEMENT_TIMEOUT_MS", 250),
    ):
        async with _relay(
            factory, upstream, key, server, bearers=bearers, clock=clock,
            sessions=signed.sessions if signed else None,  # type: ignore[arg-type]
            signer=signed.signer(key)
            if signed
            else _PinnedSigner(key, door_names=frozenset()),
            beside=beside,
            expected_wire=[_WIRE[wire_case]],
        ) as client:  # fmt: skip
            response = await client.post(
                "/mcp-identity/tools",
                content=_tool_call(),
                headers={
                    "Authorization": f"Bearer {journey.token}",
                    "Accept": "application/json, text/event-stream",
                    "Content-Type": "application/json; charset=utf-8",
                    "Last-Event-ID": "reconnect-event-17",
                    "MCP-Protocol-Version": "2026-07-28",
                    "MCP-Session-ID": "caller-session-19",
                },
            )
    (sent,) = upstream.requests
    assert seen == [_SQL["statements"][number] for number in _SQL["cases"][wire_case]], (
        f"{wire_case}: database statement order or writes changed"
    )
    if server.wake_tools and (check_watch_count or wire_case.startswith("wake:person's turn:")):
        async with factory() as db:
            watch_rows = (
                (
                    await db.execute(
                        sql_text(
                            "SELECT to_jsonb(watches) - 'created_at' AS row "
                            "FROM watches WHERE source = 'callback'"
                        )
                    )
                )
                .mappings()
                .all()
            )
        if wake_expected or wire_case.startswith("wake:person's turn:"):
            expected_row = (
                _WATCH_ROW_GRANTLESS
                if "[turn with no grant-" in wire_case
                else _WATCH_ROW_ENDED
                if wire_case.startswith("wake:person's turn:")
                else _WATCH_ROW
            )
            async with factory() as db:
                capabilities = (
                    (
                        await db.execute(
                            sql_text(
                                "SELECT to_jsonb(watch_capabilities) AS row FROM watch_capabilities"
                            )
                        )
                    )
                    .mappings()
                    .all()
                )
            observed_row = {
                "watch": [row["row"] for row in watch_rows],
                "capabilities": [row["row"] for row in capabilities],
            }
            assert observed_row == expected_row, "the wake write's stored values changed"
        else:
            assert watch_rows == [], "no other caller receives a wake link"
    compare_wire(sent, _WIRE[wire_case], response=response)
    body = json.loads(sent.content)
    meta = body["params"].pop("_meta", {})
    if server.wake_tools:
        meta.pop("wake_url", None)  # the complete URL was checked against the database row above
    assert body == json.loads(_tool_call()), "only the requester fields are the relay's"
    if server.auth == "bearer":
        assert sent.headers["authorization"] == f"Bearer {BEARER_KEY}", "the key, no token"
        return _Sent(response.status_code, {}, meta)
    claims = pyjwt.decode(
        sent.headers["authorization"].removeprefix("Bearer "),
        key.public_key(),
        algorithms=["EdDSA"],
        audience=SERVER.audience,
        options={"verify_exp": False},
    )
    jti = claims.pop("jti")
    assert isinstance(jti, str) and len(jti) == 32, "every token has its own id"
    return _Sent(response.status_code, claims, meta)


_END_UPDATES = {
    "channel routine": "UPDATE lead_intake_executions SET expires_at = :at",
    "DM routine": "UPDATE lead_intake_executions SET expires_at = :at",
    "person's turn": "UPDATE turn_origins SET expires_at = :at",
    "timer": "UPDATE task_continuations SET lease_expires_at = :at",
    "watch report in its owner's DM": "UPDATE task_continuations SET lease_expires_at = :at",
}


def _half_old(claims: dict[str, object]) -> list[str]:
    """The shapes a receiver that knows these claims refuses, as mixes of an old token's
    person with a newer marker: each rule `claims` breaks."""
    wake, room = claims.get("wake"), claims.get("room")
    broken = {
        "owner beside sub": "owner" in claims and "sub" in claims,
        "a continuation with a message": wake not in (None, "turn") and "msg" in claims,
        "a continuation naming a person": wake not in (None, "turn")
        and "sub" in claims
        and (wake, room) != ("watch_report", "dm"),
        "a turn wake without its message": wake == "turn" and "msg" not in claims,
        "a revision without its routine": "rev" in claims and "routine" not in claims,
        "a routine without its room": "routine" in claims and room is None,
        "a routine naming a message": "routine" in claims and "msg" in claims,
    }
    return [rule for rule, hit in broken.items() if hit]


@pytest.mark.parametrize("server", list(_SERVERS))
@pytest.mark.parametrize("journey", list(_JOURNEYS))
async def test_every_signed_server_matches_the_all_claims_reference(
    db_session_factory: Sessions,
    journey: str,
    server: str,
    monkeypatch: pytest.MonkeyPatch,
    fixed_row_ids: None,
    request: pytest.FixtureRequest,
) -> None:
    """Each caller signs what a server with every former claim setting on got, whatever the
    server's other settings or the old keys left in its deploy file. Stamping changes only
    the forwarded fields, and a bearer server gets its key and the same fields, no claims."""
    factory = db_session_factory
    built = await _world(factory, journey)
    now = _FIXED_NOW
    configured = _SERVERS[server]
    if configured.wake_tools:
        monkeypatch.setenv("DAIMON_WATCHES__CALLBACK_BASE_URL", "https://hooks.example.com")
    case = cast(str, request.node.nodeid)  # pyright: ignore[reportUnknownMemberType]
    sent = await _send(
        factory,
        built,
        configured,
        clock=lambda: now,
        wire_case=case,
        check_watch_count=True,
        wake_expected=bool(configured.wake_tools and journey in _WAKE_ELIGIBLE),
    )
    assert sent == _recorded_sent(case), f"{journey}, {server}"
    assert _half_old(sent.claims) == [], "never an old token's person beside a new marker"


@pytest.mark.parametrize("server", list(_SERVERS))
@pytest.mark.parametrize("place", ["room", "personal"])
async def test_workflow_steps_keep_their_request_bytes(
    db_session: AsyncSession,
    place: str,
    server: str,
    monkeypatch: pytest.MonkeyPatch,
    fixed_row_ids: None,
    request: pytest.FixtureRequest,
) -> None:
    step = {"at": "home"} if place == "room" else {"memory": "personal"}
    world, run_id, lane = await _workflow_running(db_session, step)
    person = _workflow_person(world)
    if place == "room":
        await _facts(world.sm, person, {"555": TEAM})
    binding = RelayBinding(
        "helper",
        workflow_run_id=run_id,
        execution=lane_grant(run_id, lane),
        owner=OWNER,
        dm_channel="777" if place == "personal" else None,
    )
    journey = _Journey(person, await _token(world.sm, person, binding))
    now = _FIXED_NOW
    configured = _SERVERS[server]
    if configured.wake_tools:
        monkeypatch.setenv("DAIMON_WATCHES__CALLBACK_BASE_URL", "https://hooks.example.com")
    if configured.auth == "bearer":
        configured = configured.model_copy(update={"agents": ("helper",)})
    case = cast(str, request.node.nodeid)  # pyright: ignore[reportUnknownMemberType]
    with structlog.testing.capture_logs() as logs:
        sent = await _send(world.sm, journey, configured, clock=lambda: now, wire_case=case)
    assert sent == _recorded_sent(case), f"{place}, {server}: request bytes changed"
    relayed = next(line for line in logs if line["event"] == "mcp_identity.request_relayed")
    assert relayed["workflow_run_id"] == str(run_id)
    assert relayed["agent_id"] == str(person.agent_id)
    direct = await _direct(world.sm, journey, ALL, clock=lambda: now)
    assert isinstance(direct.origin, WorkflowStep)
    assert isinstance(direct.requester, LateStep)


def _recorded_sent(case: str) -> _Sent:
    record = _WIRE[case]
    return _Sent(record["status"], record["sent_claims"], record["sent_meta"])


@pytest.mark.parametrize("journey", ["channel routine", "DM routine"])
async def test_execution_expiring_during_lookup_matches_before(
    db_session_factory: Sessions,
    journey: str,
    fixed_row_ids: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The relay reads its clock before it looks anything up; a routine's fire is judged at
    the time its row is read. A fire that ends in between signs no routine claim: the call
    signs the recorded fallback claims."""
    factory = db_session_factory
    built = await _world(factory, journey)
    read = _FIXED_NOW
    monkeypatch.setenv("DAIMON_WATCHES__CALLBACK_BASE_URL", "https://hooks.example.com")
    live_case = f"routine:{journey}:live"
    live = await _send(factory, built, ALL, clock=lambda: read, wire_case=live_case)
    assert live == _recorded_sent(live_case), "a live fire signs its routine"
    await _sql(factory, _END_UPDATES[journey], at=read + dt.timedelta(seconds=30))

    class CheckedClock(dt.datetime):
        @classmethod
        def now(cls, tz: dt.tzinfo | None = None) -> dt.datetime:
            return read + dt.timedelta(minutes=1)

    for server in _SERVERS.values():
        case = f"routine:{journey}:{server.name}:{server.auth}:{server.requester_meta}:{server.wake_tools}:ended"
        with patch.object(lead_intake, "datetime", CheckedClock):
            ended = await _send(factory, built, server, clock=lambda: read, wire_case=case)
        assert ended == _recorded_sent(case), f"{journey}: the fire ended before it was read"


@pytest.mark.parametrize("journey", ["person's turn", "timer", "watch report in its owner's DM"])
async def test_wake_expiring_during_session_lookup_matches_before(
    db_session_factory: Sessions,
    journey: str,
    fixed_row_ids: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The look for the session's turn reads the clock once; every check after it reads it
    again. A person's turn or a wake's lease that ends in between signs no wake: the call
    signs the recorded fallback claims."""
    factory = db_session_factory
    built = await _world(factory, journey)
    monkeypatch.setenv("DAIMON_WATCHES__CALLBACK_BASE_URL", "https://hooks.example.com")
    checked = _FIXED_NOW
    looked = checked - dt.timedelta(minutes=1)

    def clock() -> Callable[[], dt.datetime]:
        times = iter([looked])
        return lambda: next(times, checked)

    live_case = f"wake:{journey}:live"
    running = await _send(factory, built, ALL, clock=clock(), wire_case=live_case)
    assert running == _recorded_sent(live_case), "nothing ended yet"
    await _sql(factory, _END_UPDATES[journey], at=looked + dt.timedelta(seconds=30))
    for server in _SERVERS.values():
        case = f"wake:{journey}:{server.name}:{server.auth}:{server.requester_meta}:{server.wake_tools}:ended"
        ended = await _send(factory, built, server, clock=clock(), wire_case=case)
        assert ended == _recorded_sent(case), f"{journey}: ended after the look"


async def test_legacy_requester_stamp_rereads_the_routine(
    db_session_factory: Sessions, fixed_row_ids: None
) -> None:
    """The requester stamp reads the routine again after the token is signed: a routine
    moved in between is stamped where it posts now, while the token names where it posted."""
    factory = db_session_factory
    built = await _world(factory, "channel routine")
    now = _FIXED_NOW
    moved = _AfterSigning(factory, "UPDATE routines SET destination_id = 'chan-2'")
    sent = await _send(
        factory,
        built,
        ALL,
        clock=lambda: now,
        signed=moved,
        wire_case="routine:late requester stamp",
    )
    assert sent == _recorded_sent("routine:late requester stamp"), "late stamp bytes changed"
    direct = await _direct(factory, built, ALL, clock=lambda: now)
    assert isinstance(direct.requester, LateRoutine)
    async with factory() as db:
        destinations = (
            (await db.execute(sql_text("SELECT destination_id FROM routines"))).scalars().all()
        )
    assert destinations == ["chan-2"], "the late write's stored destination changed"


def _signing_table() -> dict[str, dict[str, str | None]]:
    """The table in `caller_claims`'s docstring: each row's caller and the claims it signs
    beyond every token's own, with the value a row fixes (`wake: turn`), else None."""
    rows: dict[str, dict[str, str | None]] = {}
    for line in (inspect.getdoc(caller_claims) or "").splitlines():
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if not line.startswith("|") or len(cells) != 2 or cells[0] in ("Caller", "---"):
            continue
        items = (item.partition(": ") for item in re.findall(r"`([^`]+)`", cells[1]))
        rows[cells[0]] = {
            name: value if value and not value.startswith("<") else None for name, _, value in items
        }
    return rows


#: The row of that table each journey here takes while it runs, and once it ended.
_ROWS = {
    "person's turn": "a person's live turn, with its grant",
    "turn with no grant": "any other turn the session runs, with a message (fallback)",
    "helper's turn": "the same, with no message, with a recorded channel (fallback)",
    "helper's turn in a DM": "the same, with no message, with a recorded channel (fallback)",
    "timer": "another queued turn in its own thread",
    "watch firing in its own thread": "a watch firing in the watch's own thread",
    "watch report in its new thread": "a watch report in the new thread its firing opened",
    "watch report in its owner's DM": "a watch report in its owner's DM",
    "channel routine": "a routine's live fire posting to a channel or thread",
    "DM routine": "a routine's live fire posting to its owner's DM",
    "agent chat": "an agent chat a signed-in person drives, with no channel",
    "agent chat in a channel": "anything else",
}
_ENDED_ROWS = {
    "person's turn": "any other turn the session runs, with a message (fallback)",
    "timer": "the same, with no message, with a recorded channel (fallback)",
    "watch report in its owner's DM": "the same, with no message and no recorded channel (fallback)",
    "channel routine": "anything else",
    "DM routine": "the same, with no message and no recorded channel (fallback)",
}
#: The rows no journey here takes, and the tests that send them through the relay.
_ROWS_ELSEWHERE = {
    "a workflow's agent step posting to a room": "test_identity_relay_workflow.py::"
    "test_a_step_at_a_channel_signs_its_workflow_as_the_routine_there_would",
    "a private workflow step in its person's DM": "test_identity_relay_workflow.py::"
    "test_a_private_step_signs_its_run_as_persons_dm",
    "a workflow's call to a connection that posts nowhere itself": "packages/core/tests/"
    "connections/test_signing.py::test_what_a_server_is_told_of_an_agents_turn",
}
#: What the docstring says beside its table: the agent's name, a routine's name and revision.
_BESIDE_THE_TABLE = {"agent_name", "routine_name", "rev"}


def test_the_signing_table_is_what_each_journey_signs() -> None:
    """The docstring's table is read, not copied: each journey's recorded claims, live and
    ended, are its row's, and every row is a journey's or named with the test that sends it."""
    table = _signing_table()
    live = "packages/adapters/mcp/tests/test_identity_relay_callers.py::test_every_signed_server_matches_the_all_claims_reference"
    cases = [
        (journey, row, _WIRE[f"{live}[{journey}-signed, stamping the requester]"]["sent_claims"])
        for journey, row in _ROWS.items()
    ] + [
        (
            f"{journey}, ended",
            row,
            _WIRE[
                f"wake:{journey}:{ALL.name}:{ALL.auth}:{ALL.requester_meta}:{ALL.wake_tools}:ended"
                if journey in ("person's turn", "timer", "watch report in its owner's DM")
                else f"routine:{journey}:{ALL.name}:{ALL.auth}:{ALL.requester_meta}:{ALL.wake_tools}:ended"
            ]["sent_claims"],
        )
        for journey, row in _ENDED_ROWS.items()
    ]
    for case, row, claims in cases:
        signed = {
            name: value
            for name, value in claims.items()
            if name not in _BESIDE_THE_TABLE | {"iss", "aud", "iat", "exp", "jti", "agent", "ws"}
        }
        fixed = {name: value for name, value in table[row].items() if value is not None}
        assert (signed.keys(), {name: signed.get(name) for name in fixed}) == (
            table[row].keys(),
            fixed,
        ), f"{case}: {row}"
    assert table.keys() == {row for _, row, _ in cases} | _ROWS_ELSEWHERE.keys(), "every row"


#: Deployments around the server called: after the last entry that kept the old settings is
#: removed, the server is listed alone.
_BESIDE: dict[str, tuple[SignedIdentityServer, ...]] = {
    "alone": (),
    "beside an entry with the old settings on": (KEPT_OLD_KEYS,),
    "beside a bearer server": (OTHER_BEARER,),
    "beside both": (KEPT_OLD_KEYS, OTHER_BEARER),
}


@pytest.mark.parametrize("journey", list(_JOURNEYS))
async def test_signed_identity_is_independent_of_other_server_entries(
    db_session_factory: Sessions, journey: str, fixed_row_ids: None
) -> None:
    """A server's claims and forwarded body come from the call alone: adding or removing
    another signed or bearer entry, or the last entry that kept the old settings on,
    changes nothing for it."""
    factory = db_session_factory
    built = await _world(factory, journey)
    now = _FIXED_NOW
    reference = _recorded_sent(f"adjacent:{journey}:alone")
    sent = {
        deployment: await _send(
            factory,
            built,
            ALL,
            clock=lambda: now,
            beside=others,
            wire_case=f"adjacent:{journey}:{deployment}",
        )
        for deployment, others in _BESIDE.items()
    }
    assert sent == dict.fromkeys(_BESIDE, reference), journey


@pytest.mark.parametrize("case", ["delayed", "foreign", "old credential"])
async def test_existing_special_calls_keep_their_complete_exchange(
    db_session_factory: Sessions,
    fixed_row_ids: None,
    case: str,
) -> None:
    """An ended turn, foreign sender and the former agent-only binding remain distinct."""
    person = await _person(db_session_factory)
    if case == "old credential":
        token = await _token(db_session_factory, person, RelayBinding("Agent A"))
    else:
        token, _ = await _chat_session(
            db_session_factory, person, "thread-1", grant="g-1", foreign=case == "foreign"
        )
        if case == "delayed":
            async with db_session_factory() as db, db.begin():
                await db.execute(sql_text("UPDATE turn_origins SET chat_session_id = NULL"))
    upstream = _WireUpstream()
    async with _relay(
        db_session_factory,
        upstream,
        _PINNED_KEY,
        ALL,
        clock=lambda: _FIXED_NOW,
        signer=_PinnedSigner(_PINNED_KEY, door_names=frozenset()),
        expected_wire=[_SPECIAL_WIRE[case]],
    ) as client:
        response = await _post(client, token, _tool_call())
    assert len(upstream.requests) == 1
    compare_wire(upstream.requests[0], _SPECIAL_WIRE[case], response=response)


async def test_malformed_outgoing_token_fails_the_record_before_receiver_parsing(
    db_session_factory: Sessions,
) -> None:
    person = await _person(db_session_factory)
    token = await _token(db_session_factory, person, RelayBinding("Agent A"))
    upstream = _Listing(_PINNED_KEY)

    class MalformedSigner(IdentitySigner):
        def token(self, claims: IdentityClaims, *, now: dt.datetime) -> str:
            return "malformed-outgoing-token"

    async with _relay(
        db_session_factory,
        upstream,
        _PINNED_KEY,
        ALL,
        clock=lambda: _FIXED_NOW,
        signer=MalformedSigner(_PINNED_KEY, door_names=frozenset()),
        expected_wire=[_SPECIAL_WIRE["old credential"]],
    ) as client:
        with pytest.raises(AssertionError, match="ordered request headers changed"):
            await _post(client, token, _tool_call())
    assert upstream.requests == [], "the receiver did not parse the malformed credential"


class _MethodPages(_Upstream):
    """Two listing pages, a resource and a notification on the existing relay route."""

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        message = json.loads(request.content)
        method = message["method"]
        if method == "notifications/initialized":
            return httpx.Response(202)
        if method == "tools/list":
            result: dict[str, object] = {
                "tools": [{"name": "first"}]
                if "cursor" not in message.get("params", {})
                else [{"name": "second"}]
            }
            if "cursor" not in message.get("params", {}):
                result["nextCursor"] = "page-2"
        elif method == "resources/read":
            result = {"contents": [{"uri": "memo://one", "text": "one"}]}
        else:
            result = {"protocolVersion": "2025-06-18", "capabilities": {}}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})


_METHOD_BODIES = (
    (
        "initialize",
        b'{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}',
    ),
    ("list first", b'{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}'),
    ("list second", b'{"jsonrpc":"2.0","id":3,"method":"tools/list","params":{"cursor":"page-2"}}'),
    (
        "resource",
        b'{"jsonrpc":"2.0","id":4,"method":"resources/read","params":{"uri":"memo://one"}}',
    ),
    ("notification", b'{"jsonrpc":"2.0","method":"notifications/initialized"}'),
)


@pytest.mark.parametrize("receiver", list(_SERVERS))
async def test_other_methods_keep_their_complete_exchange(
    db_session_factory: Sessions,
    fixed_row_ids: None,
    receiver: str,
) -> None:
    journey = await _persons_turn(db_session_factory)
    server = _SERVERS[receiver]
    upstream = _MethodPages()
    with patch.object(uuid, "uuid4", return_value=uuid.UUID(hex=_PINNED_ID)):
        async with _relay(
            db_session_factory,
            upstream,
            _PINNED_KEY,
            server,
            bearers=_BEARERS,
            clock=lambda: _FIXED_NOW,
            signer=_PinnedSigner(_PINNED_KEY, door_names=frozenset()),
            expected_wire=[_METHOD_WIRE[f"{receiver}:{name}"] for name, _ in _METHOD_BODIES],
        ) as client:
            responses = [
                await client.post(
                    "/mcp-identity/tools",
                    content=body,
                    headers={
                        "Authorization": f"Bearer {journey.token}",
                        "Accept": "application/json, text/event-stream",
                        "Content-Type": "application/json",
                        "MCP-Protocol-Version": "2025-06-18",
                        "MCP-Session-ID": "caller-session-19",
                    },
                )
                for _, body in _METHOD_BODIES
            ]
    assert len(upstream.requests) == len(responses) == len(_METHOD_BODIES)
    for (name, _), sent, response in zip(_METHOD_BODIES, upstream.requests, responses, strict=True):
        compare_wire(sent, _METHOD_WIRE[f"{receiver}:{name}"], response=response)


class _Writes(_Upstream):
    """A receiver whose `send` tool writes only for a person's own message, signed with
    `sub` and `msg`; it answers every other caller 403."""

    def __init__(self, key: SigningKey) -> None:
        super().__init__()
        self.key = key

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        claims = pyjwt.decode(
            request.headers["authorization"].removeprefix("Bearer "),
            self.key.public_key(),
            algorithms=["EdDSA"],
            audience=SERVER.audience,
            options={"verify_exp": False},
        )
        if {"sub", "msg"} <= claims.keys():
            result = {"content": [{"type": "text", "text": "sent"}]}
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": result})
        return httpx.Response(403)


@pytest.mark.parametrize("journey", list(_JOURNEYS))
async def test_a_write_is_the_receiving_servers_decision(
    db_session_factory: Sessions, journey: str, fixed_row_ids: None
) -> None:
    """The relay forwards every `tools/call`, a write included, with the caller's claims,
    and refuses none for its shape: the receiver decides. This one lets a person's turn
    holding its grant write on its first call, signed `wake: turn`, and refuses a run, a
    queued turn, a report, a helper and an agent chat."""
    factory = db_session_factory
    built = await _world(factory, journey)
    now = _FIXED_NOW
    sent = await _send(
        factory,
        built,
        ALL,
        clock=lambda: now,
        receiver=_Writes,
        wire_case=f"write:{journey}",
    )
    assert sent == _recorded_sent(f"write:{journey}"), journey


#: Turns written into a session after its tools are listed, and that list from a receiver
#: that shows `shared_find` only to a caller whose token names a person (`sub`).
_LISTED = {
    "a person's message": ["search", "shared_find"],
    # On a server without the old settings the timer named its requester, and this list
    # held `shared_find`; every signed server is told its reason and no person instead.
    "a timer in its own thread": ["search"],
}


@pytest.mark.parametrize("turn", list(_LISTED))
async def test_a_list_made_before_its_turn_is_written_waits_for_the_turn(
    committing_sessionmaker: Sessions, turn: str, fixed_row_ids: None
) -> None:
    """The provider lists a new session's tools as soon as the session exists, before its
    row and its turn's grant are written, and keeps that list. It waits for the turn and is
    signed as that turn, so a receiver that lists by `sub` alone answers each caller by
    what it signs."""
    factory = committing_sessionmaker
    person = await _person(factory)
    await _facts(factory, person, {"chan-1": TEAM, "thr-1": NARROW})
    mapping_id = uuid.uuid4()
    grant = "g-new" if turn == "a person's message" else "g-wake"
    token = await _token(factory, person, RelayBinding("Agent A", mapping_id, grant=grant))
    key = _PINNED_KEY
    upstream = _Listing(key)

    class Clock(dt.datetime):
        @classmethod
        def now(cls, tz: dt.tzinfo | None = None) -> dt.datetime:
            return _FIXED_NOW

    looked = asyncio.Event()
    original = relay_module.session_turn

    async def observed(*args: object, **kwargs: object) -> object:
        found = await original(*args, **kwargs)  # type: ignore[arg-type]
        if found.pending:
            looked.set()
        return found

    with (
        patch.object(relay_module, "session_turn", observed),
        patch.object(pyjwt.api_jwt, "datetime", Clock),
        structlog.testing.capture_logs() as logs,
    ):
        async with _relay(
            factory,
            upstream,
            key,
            turn_wait=SLOW,
            clock=lambda: _FIXED_NOW,
            signer=_PinnedSigner(key, door_names=frozenset()),
            expected_wire=[_SPECIAL_WIRE[f"pending:{turn}"]],
        ) as client:
            listing = asyncio.create_task(_post(client, token, _LIST))
            await asyncio.wait_for(looked.wait(), 1)
            if turn == "a person's message":
                await _chat_session(factory, person, "thread-1", grant=grant, mapping_id=mapping_id)
            else:
                await _continuation(factory, person, thread="thr-1", mapping_id=mapping_id)
            response = await listing
    assert response.status_code == 200, "answered once the turn holds the session"
    assert len(upstream.requests) == 1, "exactly one pending listing reached the receiver"
    compare_wire(upstream.requests[0], _SPECIAL_WIRE[f"pending:{turn}"], response=response)
    assert upstream.requests[0].content == (
        b'{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}'
    ), "a pending listing reaches the receiver with its original bytes"
    tools = [tool["name"] for tool in response.json()["result"]["tools"]]
    signed = pyjwt.decode(
        upstream.requests[0].headers["authorization"].removeprefix("Bearer "),
        key.public_key(),
        algorithms=["EdDSA"],
        audience=SERVER.audience,
        options={"verify_exp": False},
    )
    assert (tools, signed.get("msg"), signed.get("wake")) == (
        _LISTED[turn],
        *(("msg-thread-1", "turn") if turn == "a person's message" else (None, "timer")),
    ), "signed as the turn"
    awaited = next(line for line in logs if line["event"] == "mcp_identity.turn_awaited")
    relayed = next(line for line in logs if line["event"] == "mcp_identity.request_relayed")
    assert relayed["method"] == "tools/list", "the line names what was relayed"
    assert relayed["held_ms"] == awaited["waited_ms"] > 0, "and how long it was held"


async def test_a_turn_not_written_yet_is_looked_up_again_only_after_a_pause(
    db_session_factory: Sessions,
) -> None:
    """The wait for a session's turn pauses before every look after the first."""
    factory = db_session_factory
    person = await _person(factory)
    token = await _token(factory, person, RelayBinding("Agent A", uuid.uuid4(), grant="g-1"))
    loop = asyncio.get_running_loop()
    looked: list[float] = []

    def sessions() -> AsyncSession:
        looked.append(loop.time())
        return factory()

    wait = TurnWait(timeout_s=0.2, poll_initial_s=0.02, poll_max_s=0.02)
    upstream = _Upstream()
    with structlog.testing.capture_logs() as logs:
        async with _relay(
            factory, upstream, generate_signing_key(), turn_wait=wait,
            sessions=sessions,  # type: ignore[arg-type]
        ) as client:  # fmt: skip
            response = await _post(client, token, _LIST)
    assert (response.status_code, response.headers.get("retry-after")) == (503, "5")
    assert upstream.requests == [], "the pending list never reaches the receiver"
    assert [line["reason"] for line in logs if line["event"] == "mcp_identity.relay_refused"] == [
        "turn_not_bound"
    ]
    assert not any(line["event"] == "mcp_identity.turn_awaited" for line in logs)
    gaps = [later - earlier for earlier, later in zip(looked, looked[1:], strict=False)]
    assert len(looked) >= 3 and min(gaps) >= 0.015, f"a pause before each look again: {gaps}"


@pytest.mark.parametrize("caller", ["workflow", "driver"])
async def test_requester_reads_current_state_after_identity_is_signed(
    db_session: AsyncSession, db_session_factory: Sessions, caller: str
) -> None:
    if caller == "workflow":
        world, run_id, lane = await _workflow_running(db_session, {"at": "home"})
        factory, person = world.sm, _workflow_person(world)
        await _facts(factory, person, {"555": TEAM})
        binding = RelayBinding(
            "helper", workflow_run_id=run_id, execution=lane_grant(run_id, lane), owner=OWNER
        )
        change = "UPDATE workflow_runs SET status = 'succeeded'"
        server = ALL
    else:
        factory = db_session_factory
        person = await _person(factory)
        binding = RelayBinding("Agent A", agent_chat="sesn_chat")
        await _agent_chat(factory, person, signed_in=True)
        change = "UPDATE usage_reconcile_progress SET agent_chat_signed_in = FALSE"
        server = ALL.model_copy(update={"agent_chat_requester": True})
    token = await _token(factory, person, binding)
    signed = _AfterSigning(factory, change)
    upstream = _Upstream()
    bind = factory.kw["bind"]
    engine = bind.engine if isinstance(bind, AsyncConnection) else bind
    with statements(engine) as seen:
        async with _relay(
            factory, upstream, _PINNED_KEY, server,
            sessions=signed.sessions,  # type: ignore[arg-type]
            signer=signed.signer(_PINNED_KEY), clock=lambda: _FIXED_NOW,
        ) as client:  # fmt: skip
            response = await _post(client, token, _tool_call())
    assert response.status_code == 200 and len(upstream.requests) == 1
    claims = pyjwt.decode(
        upstream.requests[0].headers["authorization"].removeprefix("Bearer "),
        _PINNED_KEY.public_key(),
        algorithms=["EdDSA"],
        audience=server.audience,
        options={"verify_exp": False},
    )
    if caller == "workflow":
        assert claims["workflow"] == str(world.workflow_id) and claims["channel"] == "555"
    else:
        assert (claims["sub"], claims["chat"]) == ("discord:user-1", "agent")
    assert json.loads(upstream.requests[0].content)["params"].get("_meta", {}) == {}
    assert any("UPDATE" in statement for statement in seen), "the state changed after signing"
    updated = next(index for index, statement in enumerate(seen) if "UPDATE" in statement)
    assert any("SELECT" in statement for statement in seen[updated + 1 :]), (
        "requester state was read again"
    )


def test_continuation_reasons_have_one_variant_each() -> None:
    follow = set(get_args(FollowUpReason))
    watch = set(get_args(WatchReportReason))
    assert follow.isdisjoint(watch)
    assert follow | watch == set(get_args(ContinuationReason))
    assert watch == {"watch_fired", "watch_report"}
    assert follow == {
        "task_handoff",
        "private_input_applied",
        "timer",
        "github_access_ready",
        "job_finished",
        "confirmed_call",
    }


async def _direct_source(factory: Sessions, journey: _Journey) -> AuthenticatedSource:
    access = await DaimonJWTVerifier(secret=SECRET, sessionmaker=factory).verify_token(
        journey.token
    )
    assert access is not None
    claims = access.claims
    person = claims.get("platform_user_id")
    workspace = claims.get("external_id")
    return AuthenticatedSource(
        tenant_id=journey.person.tenant_id,
        account_id=journey.person.account_id,
        agent_id=journey.person.agent_id,
        binding=parse_relay_claim(claims[RELAY_CLAIM]),
        platform=str(claims.get("platform") or ""),
        workspace=workspace if isinstance(workspace, str) else None,
        person=person if isinstance(person, str) else None,
        foreign_home=False,
        held_channel=lambda: None,
    )


async def _direct(
    factory: Sessions,
    journey: _Journey,
    server: SignedIdentityServer = ALL,
    *,
    clock: Callable[[], dt.datetime] = lambda: _FIXED_NOW,
):
    source = await _direct_source(factory, journey)
    parsed = read_request_body(_tool_call().encode())
    reads = _relay_reads(source, factory, clock, TurnWait(timeout_s=0.05), server, None, parsed)
    return await verify(
        source, reads, server, public_url=None, post=True, listing=False, unreadable=False
    )


_DIRECT_VARIANTS = {
    "person's turn": Chat,
    "turn with no grant": FallbackTurn,
    "helper's turn": FallbackTurn,
    "helper's turn in a DM": FallbackTurn,
    "timer": FollowUp,
    "watch firing in its own thread": WatchReport,
    "watch report in its new thread": WatchReport,
    "watch report in its owner's DM": WatchReport,
    "channel routine": RoutineFire,
    "DM routine": RoutineFire,
    "agent chat": AgentChat,
    "agent chat in a channel": Unknown,
}


@pytest.mark.parametrize("journey", list(_DIRECT_VARIANTS))
async def test_direct_caller_variant_projects_the_recorded_claims(
    db_session_factory: Sessions, journey: str, fixed_row_ids: None
) -> None:
    built = await _world(db_session_factory, journey)
    who = await _direct(db_session_factory, built)
    assert type(who.origin) is _DIRECT_VARIANTS[journey]
    assert (turn_of(who) is not None) == (
        journey not in {"channel routine", "agent chat", "agent chat in a channel"}
    )
    case = (
        "packages/adapters/mcp/tests/test_identity_relay_callers.py::"
        "test_every_signed_server_matches_the_all_claims_reference"
        f"[{journey}-signed, stamping the requester]"
    )
    assert plain_claims(who, ALL).payload(now=_FIXED_NOW) == _recorded_sent(case).claims


@pytest.mark.parametrize("reason", get_args(ContinuationReason))
async def test_each_running_reason_constructs_its_own_variant(
    db_session_factory: Sessions, reason: ContinuationReason
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM, "thr-1": NARROW})
    token = await _continuation(db_session_factory, person, reason=reason)
    who = await _direct(db_session_factory, _Journey(person, token))
    expected = WatchReport if reason in ("watch_fired", "watch_report") else FollowUp
    assert type(who.origin) is expected
    assert who.origin.reason == reason


async def test_direct_caller_keeps_foreign_home_out_of_claims_and_requester(
    db_session_factory: Sessions,
) -> None:
    built = await _world(db_session_factory, "person's turn")
    source = dataclasses.replace(await _direct_source(db_session_factory, built), foreign_home=True)
    parsed = read_request_body(_tool_call().encode())
    reads = _relay_reads(
        source, db_session_factory, lambda: _FIXED_NOW, TurnWait(), ALL, None, parsed
    )
    who = await verify(
        source, reads, ALL, public_url=None, post=True, listing=False, unreadable=False
    )
    assert isinstance(who, LegacyOnly) and isinstance(who.origin, Unknown)
    assert turn_of(who) is None and who.requester is None
    assert "sub" not in plain_claims(who, ALL).payload(now=_FIXED_NOW)


async def test_direct_caller_keeps_ended_turn_and_late_requester_distinct(
    db_session_factory: Sessions,
) -> None:
    built = await _world(db_session_factory, "person's turn")
    first = await _direct(db_session_factory, built)
    assert isinstance(first.origin, Chat) and isinstance(first.requester, TurnOriginRow)
    entry = ALL.model_copy(update={"wake_tools": frozenset({"send"})})
    stamp = await requester(first, entry, sessions=db_session_factory, tool="send")
    assert stamp.wake_origin == first.origin.turn and stamp.kind == "person"
    late = first.origin.turn.expires_at + dt.timedelta(seconds=1)
    times = iter([_FIXED_NOW, late])
    second = await _direct(db_session_factory, built, clock=lambda: next(times, late))
    assert isinstance(second.origin, FallbackTurn) and isinstance(second.requester, TurnOriginRow)
    stamp = await requester(second, entry, sessions=db_session_factory, tool="send")
    assert stamp.wake_origin == second.origin.turn, "callback eligibility keeps the ended turn"


@pytest.mark.parametrize("lookup", ["turn", "driver"])
async def test_direct_listing_reports_which_evidence_is_pending(
    db_session_factory: Sessions, lookup: str
) -> None:
    person = await _person(db_session_factory)
    binding = (
        RelayBinding("Agent A", uuid.uuid4(), grant="g-missing")
        if lookup == "turn"
        else RelayBinding("Agent A", chat_grant="g-missing")
    )
    source = await _direct_source(
        db_session_factory, _Journey(person, await _token(db_session_factory, person, binding))
    )
    parsed = read_request_body(_LIST.encode())
    reads = _relay_reads(
        source, db_session_factory, lambda: _FIXED_NOW, TurnWait(), ALL, None, parsed
    )

    async def exhausted(_lookup: Callable[[], Awaitable[SessionTurn]]) -> tuple[SessionTurn, float]:
        return SessionTurn(pending=True), 0.01

    reads = dataclasses.replace(reads, wait=exhausted)
    who = await verify(
        source, reads, ALL, public_url=None, post=True, listing=True, unreadable=False
    )
    assert who == Pending(lookup)


async def test_bearer_keeps_the_turn_without_signing_reads(db_session_factory: Sessions) -> None:
    built = await _world(db_session_factory, "person's turn")
    source = await _direct_source(db_session_factory, built)
    parsed = read_request_body(_tool_call().encode())
    reads = _relay_reads(
        source, db_session_factory, lambda: _FIXED_NOW, TurnWait(), BEARER_SERVER, None, parsed
    )

    def forbidden(_turn: TurnOriginRow):
        raise AssertionError("bearer calls do not read signing placement")

    reads = dataclasses.replace(reads, operation=forbidden)
    who = await verify(
        source,
        reads,
        BEARER_SERVER,
        public_url=None,
        post=True,
        listing=False,
        unreadable=False,
    )
    assert isinstance(who, LegacyOnly) and isinstance(who.origin, FallbackTurn)
    assert who.legacy == LegacyAttribution(None, None)
    assert isinstance(who.requester, TurnOriginRow)


async def test_creation_grant_signs_chat_without_becoming_a_direct_requester(
    db_session_factory: Sessions,
) -> None:
    person = await _person(db_session_factory)
    await record_driver(
        db_session_factory,
        managed_session_id="sesn_created",
        provenance=SessionProvenance(
            grant="g-created", channel_id=None, account_id=person.account_id
        ),
        signed_in_person=True,
        session_status=None,
        earlier=EarlierTurn(open=False),
        new_session=True,
    )
    binding = RelayBinding("Agent A", chat_grant="g-created")
    journey = _Journey(person, await _token(db_session_factory, person, binding))
    server = ALL.model_copy(update={"agent_chat_requester": True})
    who = await _direct(db_session_factory, journey, server)
    assert isinstance(who.origin, AgentChat) and who.requester is None
    assert (await requester(who, server, sessions=db_session_factory, tool="send")).kind is None

    direct_token = await _agent_chat(db_session_factory, person, signed_in=True)
    direct = await _direct(db_session_factory, _Journey(person, direct_token), server)
    assert isinstance(direct.origin, AgentChat) and isinstance(direct.requester, LateDriver)
    stamp = await requester(direct, server, sessions=db_session_factory, tool="send")
    assert (stamp.person, stamp.kind, stamp.conversation, stamp.wake_origin) == (
        "user-1",
        "agent_chat",
        None,
        None,
    )


async def test_workflow_owner_mismatch_has_no_signed_step_or_late_requester(
    db_session: AsyncSession,
) -> None:
    world, run_id, lane = await _workflow_running(db_session, {"at": "home"})
    person = _workflow_person(world)
    wrong = RelayBinding(
        "helper", workflow_run_id=run_id, execution=lane_grant(run_id, lane), owner="other"
    )
    journey = _Journey(person, await _token(world.sm, person, wrong))
    who = await _direct(world.sm, journey)
    assert isinstance(who.origin, Unknown) and isinstance(who.requester, LateStep)
    assert (await requester(who, ALL, sessions=world.sm, tool="send")).kind is None


async def test_no_evidence_produces_an_empty_requester_stamp(db_session_factory: Sessions) -> None:
    person = await _person(db_session_factory)
    journey = _Journey(person, await _token(db_session_factory, person, RelayBinding("Agent A")))
    who = await _direct(db_session_factory, journey)
    stamp = await requester(who, ALL, sessions=db_session_factory, tool="send")
    assert (stamp.person, stamp.conversation, stamp.kind, stamp.wake_origin) == (
        None,
        None,
        None,
        None,
    )


async def test_paused_routine_keeps_its_place_without_a_revision(
    db_session_factory: Sessions, fixed_row_ids: None
) -> None:
    built = await _world(db_session_factory, "channel routine")
    await _sql(db_session_factory, "UPDATE routines SET enabled = FALSE")
    who = await _direct(db_session_factory, built)
    assert isinstance(who.origin, RoutineFire)
    claims = plain_claims(who, ALL).payload(now=_FIXED_NOW)
    assert (claims["routine"], claims["channel"], claims["room"]) == (
        "00000000-0000-0000-0000-000000000003",
        "chan-1",
        "team",
    )
    assert "rev" not in claims
