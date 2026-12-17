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

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import base64
import dataclasses
import datetime as dt
import hashlib
import inspect
import json
import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from unittest.mock import patch

import httpx
import pytest
import structlog
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from daimon.adapters.mcp.identity_relay import TurnWait
from daimon.core.audience_facts import RoomFacts
from daimon.core.config import McpIdentitySettings, SignedIdentityServer
from daimon.core.lead_intake_execution import lane_grant
from daimon.core.mcp_identity import (
    IdentityClaims,
    IdentitySigner,
    RelayBinding,
    SigningKey,
    caller_claims,
    generate_signing_key,
    routine_destination_key,
)
from daimon.core.stores import watches
from daimon.core.stores.audience_facts import StoredRoom
from daimon.core.stores.domain import Role, helper_thread_key
from daimon.core.stores.routines import get_routine
from daimon.core.stores.turn_origins import bind_origin_session, create_origin
from pydantic import SecretStr
from sqlalchemy import text as sql_text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_identity_relay import (
    _BEARERS,
    _LIST,
    BEARER_KEY,
    BEARER_SERVER,
    OWNER,
    SERVER,
    SLOW,
    WAKE_SERVER,
    _agent_chat,
    _chat_session,
    _dm_fire,
    _identity,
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


@dataclasses.dataclass(frozen=True)
class _Journey:
    person: _Person
    token: str
    #: The routine the call runs for, if any.
    routine: uuid.UUID | None = None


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
    return _Journey(person, token, routine_id)


async def _dm_routine(factory: Sessions) -> _Journey:
    """A live fire of the owner's DM routine, its turn in a fresh DM scope."""
    person = await _owner(factory)
    routine_id, token, _ = await _dm_fire(factory, person)
    return _Journey(person, token, routine_id)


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
                signed = super().token(claims, now=now)
                armed._armed = True
                return signed

        return Signer(key)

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
    answer_headers: tuple[tuple[bytes, bytes], ...] = (
        (b"content-type", b"application/json"),
        (b"mcp-session-id", b"up-1"),
    )
    answer_chunks: tuple[bytes, ...] = (b'{"jsonrpc":"2.0","id":1,"result":{}}',)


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


def _compare_wire(
    request: httpx.Request,
    response: httpx.Response,
    server: SignedIdentityServer,
    expected: _Sent,
) -> None:
    """Compare bytes before either the request or the answer is parsed."""
    assert request.method == "POST", "the upstream verb stays POST"
    assert str(request.url) == "https://tools.example.com/mcp", "the destination stays fixed"
    if server.auth == "bearer":
        authorization = b"Bearer bearer-key-1"
    else:
        order = (
            "iss",
            "aud",
            "iat",
            "exp",
            "agent",
            "agent_name",
            "sub",
            "ws",
            "channel",
            "msg",
            "room",
            "room_by",
            "routine",
            "wake",
            "rev",
            "routine_name",
            "workflow",
            "workflow_rev",
            "workflow_name",
            "owner",
            "chat",
        )
        payload = {name: expected.claims[name] for name in order if name in expected.claims}
        payload["jti"] = _PINNED_ID
        header = b'{"alg":"EdDSA","typ":"JWT"}'
        claims = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode()
        encoded = b".".join(
            base64.urlsafe_b64encode(part).rstrip(b"=") for part in (header, claims)
        )
        signature = base64.urlsafe_b64encode(_PINNED_KEY.sign(encoded)).rstrip(b"=")
        authorization = b"Bearer " + encoded + b"." + signature
    original = b'{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "send", "arguments": {"text": "hi"}}}'
    if server.requester_meta:
        body = (
            b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"send","arguments":{"text":"hi"},"_meta":'
            + json.dumps(expected.meta, separators=(",", ":"), ensure_ascii=False).encode()
            + b"}}"
        )
    else:
        body = original
    assert request.content == body, "forwarded body bytes changed"
    assert tuple(sorted((name.lower(), value) for name, value in request.headers.raw)) == tuple(
        sorted(
            (
                (b"host", b"tools.example.com"),
                (b"accept", b"*/*"),
                (b"accept-encoding", b"gzip, deflate, br, zstd"),
                (b"connection", b"keep-alive"),
                (b"user-agent", b"python-httpx/0.28.1"),
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode()),
                (b"authorization", authorization),
            )
        )
    ), "complete forwarded headers changed"
    assert response.status_code == expected.status, "answer status changed"
    assert tuple(sorted((name.lower(), value) for name, value in response.headers.raw)) == tuple(
        sorted(expected.answer_headers)
    ), "complete answer headers changed"
    assert (response.content,) == expected.answer_chunks, "answer chunks changed"


async def _send(
    factory: Sessions,
    journey: _Journey,
    server: SignedIdentityServer,
    *,
    clock: Callable[[], dt.datetime],
    signed: _AfterSigning | None = None,
    beside: tuple[SignedIdentityServer, ...] = (),
    receiver: Callable[[SigningKey], _Upstream] = lambda _: _Upstream(),
    expected_wire: _Sent | None = None,
    wake_expected: bool = False,
) -> _Sent:
    """One tool call through the relay, to `server` answered by `receiver`, in a deployment
    that also lists `beside`: its status, the claims it signed and the requester fields it
    forwarded. The rest of the body must arrive as sent, and the token's own id is checked
    and left out. With `signed`, the relay reads and signs through it."""
    key = _PINNED_KEY if expected_wire is not None else generate_signing_key()
    upstream = receiver(key)
    bearers = {**_BEARERS, **{s.name: SecretStr("k-2") for s in beside if s.auth == "bearer"}}
    wake_patch = (
        patch.object(watches, "new_callback_token", return_value=_WAKE_TOKEN)
        if server.wake_tools
        else nullcontext()
    )
    with wake_patch:
        async with _relay(
            factory, upstream, key, server, bearers=bearers, clock=clock,
            sessions=signed.sessions if signed else None,  # type: ignore[arg-type]
            signer=signed.signer(key) if signed else _PinnedSigner(key) if expected_wire else None,
            beside=beside,
        ) as client:  # fmt: skip
            response = await _post(client, journey.token, _tool_call())
    (sent,) = upstream.requests
    if expected_wire is not None:
        if server.wake_tools:
            async with factory() as db:
                watch_ids = (
                    (await db.execute(sql_text("SELECT id FROM watches WHERE source = 'callback'")))
                    .scalars()
                    .all()
                )
            if wake_expected:
                assert len(watch_ids) == 1, "one wake watch is made"
                expected_wire = dataclasses.replace(
                    expected_wire,
                    meta=expected_wire.meta
                    | {
                        "wake_url": "https://hooks.example.com/callbacks/watches/"
                        f"{watch_ids[0]}/{_WAKE_TOKEN}"
                    },
                )
            else:
                assert watch_ids == [], "no other caller receives a wake link"
        _compare_wire(sent, response, server, expected_wire)
    body = json.loads(sent.content)
    meta = body["params"].pop("_meta", {})
    if server.wake_tools:
        meta.pop("wake_url", None)  # the complete URL was checked against the database row above
    assert body == json.loads(_tool_call()), "only the requester fields are the relay's"
    if server.auth == "bearer":
        assert sent.headers["authorization"] == f"Bearer {BEARER_KEY}", "the key, no token"
        return _Sent(response.status_code, {}, meta)
    if expected_wire is not None:
        return _Sent(response.status_code, expected_wire.claims, meta)
    claims = _identity(sent, key)
    jti = claims.pop("jti")
    assert isinstance(jti, str) and len(jti) == 32, "every token has its own id"
    return _Sent(response.status_code, claims, meta)


def _base(journey: _Journey, now: dt.datetime) -> dict[str, object]:
    """The claims every call here signs: the server, the agent, the name its turn answers
    under, and the workspace."""
    issued = int(now.timestamp())
    return {
        "iss": "daimon-test",
        "aud": "https://tools.example.com",
        "iat": issued,
        "exp": issued + 120,
        "agent": str(journey.person.agent_id),
        "agent_name": "Helper",
        "ws": "discord:guild-1",
    }


async def _routine_claims(factory: Sessions, journey: _Journey) -> dict[str, object]:
    """A routine run's id and the revision its approval is bound to."""
    assert journey.routine is not None, "a routine's journey"
    async with factory() as db:
        row = await get_routine(db, journey.routine, tenant_id=journey.person.tenant_id)
    assert row is not None, "the routine still exists"
    return {
        "routine": str(row.id),
        "rev": hashlib.sha256(
            json.dumps(
                {
                    "v": 1,
                    "tenant": str(row.tenant_id),
                    "ws": "discord:guild-1",
                    "routine": str(row.id),
                    "owner": row.created_by_user_id or "",
                    "agent": row.agent_name,
                    "prompt": row.trigger_message,
                    "destination_kind": row.destination_kind or "",
                    "destination_id": row.destination_id or "",
                    "channel_id": row.channel_id or "",
                },
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            ).encode()
        ).hexdigest(),
    }


def _thread(channel: str, parent: str) -> dict[str, object]:
    return {"place_type": "thread", "channel_id": channel, "parent_channel_id": parent}


_CHANNEL_1: dict[str, object] = {
    "place_type": "channel",
    "channel_id": "chan-1",
    "parent_channel_id": None,
}
_UNOPENED_DM: dict[str, object] = {
    "place_type": "dm",
    "channel_id": None,
    "parent_channel_id": None,
}
_PERSON: dict[str, object] = {
    "sub": "discord:user-1",
    "channel": "chan-1",
    "msg": "msg-chan-1",
    "room": "team",
}

#: What each caller signs beyond `_base` on every signed server, recorded with every former
#: claim setting on, and the requester fields a stamping server forwards. A routine's run
#: also signs its id and revision (`_routine_claims`); only the channel routine has a name.
_EXPECTED: dict[str, tuple[dict[str, object], dict[str, object], bool]] = {
    "person's turn": (
        {**_PERSON, "wake": "turn"},
        {"requester_platform_user_id": "user-1", "requester_kind": "person",
         "requester_conversation": _CHANNEL_1},
        False,
    ),
    "turn with no grant": (
        _PERSON,
        {"requester_platform_user_id": "user-1", "requester_kind": "person",
         "requester_conversation": _CHANNEL_1},
        False,
    ),
    "helper's turn": (
        {"sub": "discord:user-1", "channel": "chan-1", "room": "team"},
        {"requester_platform_user_id": "user-1", "requester_kind": "person",
         "requester_conversation": _CHANNEL_1},
        False,
    ),
    "helper's turn in a DM": (
        {"sub": "discord:user-1", "channel": DM_CHANNEL, "room": "dm"},
        {"requester_platform_user_id": "user-1", "requester_kind": "person",
         "requester_conversation": {**_UNOPENED_DM, "channel_id": DM_CHANNEL}},
        False,
    ),
    "timer": (
        {"channel": TIMER_THREAD, "room": "narrow", "wake": "timer"},
        {"requester_platform_user_id": "user-1", "requester_kind": "routine",
         "requester_conversation": _thread(TIMER_THREAD, "chan-1")},
        False,
    ),
    "watch firing in its own thread": (
        {"channel": TIMER_THREAD, "room": "narrow", "wake": "watch_fired"},
        {"requester_platform_user_id": "user-1", "requester_kind": "routine",
         "requester_conversation": _thread(TIMER_THREAD, "chan-1")},
        False,
    ),
    "watch report in its new thread": (
        {"channel": NEW_THREAD, "room": "narrow", "wake": "watch_report"},
        {"requester_platform_user_id": "user-1", "requester_kind": "routine",
         "requester_conversation": _thread(NEW_THREAD, REPORT_PARENT)},
        False,
    ),
    "watch report in its owner's DM": (
        {"sub": "discord:user-1", "channel": "555", "room": "dm", "wake": "watch_report"},
        {"requester_platform_user_id": "user-1", "requester_kind": "routine",
         "requester_conversation": _UNOPENED_DM},
        False,
    ),
    "channel routine": (
        {"agent_name": "Agent A", "channel": "chan-1", "room": "team",
         "owner": "discord:user-1", "routine_name": "Digest"},
        {"requester_platform_user_id": "user-1", "requester_kind": "routine",
         "requester_conversation": _CHANNEL_1},
        True,
    ),
    "DM routine": (
        {"sub": f"discord:{OWNER}", "channel": "555", "room": "dm"},
        {"requester_platform_user_id": OWNER, "requester_kind": "routine",
         "requester_conversation": _UNOPENED_DM},
        True,
    ),
    "agent chat": ({"agent_name": "Agent A", "sub": "discord:user-1", "chat": "agent"}, {}, False),
    "agent chat in a channel": ({"agent_name": "Agent A"}, {}, False),
}  # fmt: skip
#: What a caller signs once the run or turn it named has ended, unchanged by the removal of
#: the claim settings: what its turn's own record names (the table's fallback rows), or for
#: a channel routine with no turn, nobody. A DM routine's or DM report's turn records no
#: channel, so it names only the owner as `sub`, with no routine or reason.
_ENDED: dict[str, dict[str, object]] = {
    "person's turn": _PERSON,
    "timer": {"sub": "discord:user-1", "channel": TIMER_THREAD, "room": "narrow"},
    "watch report in its owner's DM": {"sub": "discord:user-1"},
    "channel routine": {"agent_name": "Agent A"},
    "DM routine": {"sub": f"discord:{OWNER}"},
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
    db_session_factory: Sessions, journey: str, server: str, monkeypatch: pytest.MonkeyPatch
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
    meta = _EXPECTED[journey][1]
    expected = (
        await _every(factory, journey, built, now)
        if configured.auth == "signed"
        else _Sent(200, {}, meta)
    )
    if not configured.requester_meta:
        expected = dataclasses.replace(expected, meta={})
    sent = await _send(
        factory,
        built,
        configured,
        clock=lambda: now,
        expected_wire=expected,
        wake_expected=bool(configured.wake_tools and journey in _WAKE_ELIGIBLE),
    )
    if configured.auth == "signed":
        assert (expected.claims["iat"], expected.claims["exp"]) == (1767225600, 1767225720)
    assert sent == expected, f"{journey}, {server}"
    assert _half_old(sent.claims) == [], "never an old token's person beside a new marker"


@pytest.mark.parametrize("server", list(_SERVERS))
@pytest.mark.parametrize("place", ["room", "personal"])
async def test_workflow_steps_keep_their_request_bytes(
    db_session: AsyncSession,
    place: str,
    server: str,
    monkeypatch: pytest.MonkeyPatch,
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
    claims = _base(journey, now) | {
        "agent_name": "helper",
        "workflow": str(world.workflow_id),
        "workflow_rev": hashlib.sha256(
            json.dumps(
                {
                    "v": 1,
                    "tenant": str(world.tenant_id),
                    "ws": "discord:guild-1",
                    "workflow": str(world.workflow_id),
                    "version": 1,
                },
                sort_keys=True,
                separators=(",", ":"),
            ).encode()
        ).hexdigest(),
        "workflow_name": "T",
    }
    if place == "room":
        claims |= {"channel": "555", "room": "team", "owner": f"discord:{OWNER}"}
        conversation = {"place_type": "channel", "channel_id": "555", "parent_channel_id": None}
    else:
        claims |= {"sub": f"discord:{OWNER}", "channel": "777", "room": "dm"}
        conversation = _UNOPENED_DM
    meta: dict[str, object] = {
        "requester_platform_user_id": OWNER,
        "requester_kind": "routine",
        "requester_conversation": conversation,
    }
    configured = _SERVERS[server]
    if configured.wake_tools:
        monkeypatch.setenv("DAIMON_WATCHES__CALLBACK_BASE_URL", "https://hooks.example.com")
    if configured.auth == "bearer":
        configured = configured.model_copy(update={"agents": ("helper",)})
    expected = _Sent(
        200,
        claims if configured.auth == "signed" else {},
        meta if configured.requester_meta else {},
    )
    if configured.auth == "signed":
        assert (expected.claims["iat"], expected.claims["exp"]) == (1767225600, 1767225720)
    sent = await _send(world.sm, journey, configured, clock=lambda: now, expected_wire=expected)
    assert sent == expected, f"{place}, {server}: request bytes changed"


def _ended(journey: str, built: _Journey, now: dt.datetime) -> _Sent:
    """What `journey` signs and stamps once its run or turn ended before the check, at `now`."""
    return _Sent(200, _base(built, now) | _ENDED[journey], _EXPECTED[journey][1])


async def _every(factory: Sessions, journey: str, built: _Journey, now: dt.datetime) -> _Sent:
    """What `journey` signs and stamps on a signed, stamping server, at `now`."""
    every, meta, routine = _EXPECTED[journey]
    routine_claims = await _routine_claims(factory, built) if routine else {}
    return _Sent(200, _base(built, now) | every | routine_claims, meta)


@pytest.mark.parametrize("journey", ["channel routine", "DM routine"])
async def test_execution_expiring_during_lookup_matches_before(
    db_session_factory: Sessions, journey: str
) -> None:
    """The relay reads its clock before it looks anything up; a routine's fire is judged at
    the time its row is read. A fire that ends in between signs no routine claim: the call
    signs what is left (`_ENDED`)."""
    factory = db_session_factory
    built = await _world(factory, journey)
    read = _FIXED_NOW
    live_expected = await _every(factory, journey, built, read)
    live = await _send(factory, built, ALL, clock=lambda: read, expected_wire=live_expected)
    assert live == live_expected, "a live fire signs its routine"
    await _sql(
        factory,
        "UPDATE lead_intake_executions SET expires_at = :at",
        at=read - dt.timedelta(seconds=30),
    )
    for server in _SERVERS.values():
        expected = _ended(journey, built, read)
        if server.auth == "bearer":
            expected = dataclasses.replace(expected, claims={})
        if not server.requester_meta:
            expected = dataclasses.replace(expected, meta={})
        ended = await _send(factory, built, server, clock=lambda: read, expected_wire=expected)
        assert ended == expected, f"{journey}: the fire ended before it was read"


#: What ends between the relay's look for the session's turn and the checks after it.
_ENDS = {
    "person's turn": "UPDATE turn_origins SET expires_at = :at",
    "timer": "UPDATE task_continuations SET lease_expires_at = :at",
    "watch report in its owner's DM": "UPDATE task_continuations SET lease_expires_at = :at",
}


@pytest.mark.parametrize("journey", list(_ENDS))
async def test_wake_expiring_during_session_lookup_matches_before(
    db_session_factory: Sessions, journey: str
) -> None:
    """The look for the session's turn reads the clock once; every check after it reads it
    again. A person's turn or a wake's lease that ends in between signs no wake: the call
    signs what is left (`_ENDED`)."""
    factory = db_session_factory
    built = await _world(factory, journey)
    checked = _FIXED_NOW
    looked = checked - dt.timedelta(minutes=1)

    def clock() -> Callable[[], dt.datetime]:
        times = iter([looked])
        return lambda: next(times, checked)

    running_expected = await _every(factory, journey, built, checked)
    running = await _send(factory, built, ALL, clock=clock(), expected_wire=running_expected)
    assert running == running_expected, "nothing ended yet"
    await _sql(factory, _ENDS[journey], at=looked + dt.timedelta(seconds=30))
    for server in _SERVERS.values():
        expected = _ended(journey, built, checked)
        if server.auth == "bearer":
            expected = dataclasses.replace(expected, claims={})
        if not server.requester_meta:
            expected = dataclasses.replace(expected, meta={})
        ended = await _send(factory, built, server, clock=clock(), expected_wire=expected)
        assert ended == expected, f"{journey}: ended after the look"


async def test_legacy_requester_stamp_rereads_the_routine(db_session_factory: Sessions) -> None:
    """The requester stamp reads the routine again after the token is signed: a routine
    moved in between is stamped where it posts now, while the token names where it posted."""
    factory = db_session_factory
    built = await _world(factory, "channel routine")
    now = dt.datetime.now(dt.UTC)
    signed = await _every(factory, "channel routine", built, now)
    moved = _AfterSigning(factory, "UPDATE routines SET destination_id = 'chan-2'")
    sent = await _send(factory, built, ALL, clock=lambda: now, signed=moved)
    stamped = {"place_type": "channel", "channel_id": "chan-2", "parent_channel_id": None}
    assert sent == dataclasses.replace(
        signed, meta=signed.meta | {"requester_conversation": stamped}
    ), "the token as signed, the stamp as the routine is now"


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
}
#: What the docstring says beside its table: the agent's name, a routine's name and revision.
_BESIDE_THE_TABLE = {"agent_name", "routine_name", "rev"}


def test_the_signing_table_is_what_each_journey_signs() -> None:
    """The docstring's table is read, not copied: each journey's recorded claims, live and
    ended, are its row's, and every row is a journey's or named with the test that sends it."""
    table = _signing_table()
    cases = [
        (journey, _ROWS[journey], claims | ({"routine": "<id>"} if routine else {}))
        for journey, (claims, _, routine) in _EXPECTED.items()
    ] + [(f"{journey}, ended", _ENDED_ROWS[journey], claims) for journey, claims in _ENDED.items()]
    for case, row, claims in cases:
        signed = {name: value for name, value in claims.items() if name not in _BESIDE_THE_TABLE}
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
    db_session_factory: Sessions, journey: str
) -> None:
    """A server's claims and forwarded body come from the call alone: adding or removing
    another signed or bearer entry, or the last entry that kept the old settings on,
    changes nothing for it."""
    factory = db_session_factory
    built = await _world(factory, journey)
    now = dt.datetime.now(dt.UTC)
    reference = await _every(factory, journey, built, now)
    sent = {
        deployment: await _send(factory, built, ALL, clock=lambda: now, beside=others)
        for deployment, others in _BESIDE.items()
    }
    assert sent == dict.fromkeys(_BESIDE, reference), journey


class _Writes(_Upstream):
    """A receiver whose `send` tool writes only for a person's own message, signed with
    `sub` and `msg`; it answers every other caller 403."""

    def __init__(self, key: SigningKey) -> None:
        super().__init__()
        self.key = key

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if {"sub", "msg"} <= _identity(request, self.key).keys():
            result = {"content": [{"type": "text", "text": "sent"}]}
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": result})
        return httpx.Response(403)


#: The journeys that receiver lets write: a person's own message, with or without its grant.
_WRITERS = {"person's turn", "turn with no grant"}


@pytest.mark.parametrize("journey", list(_JOURNEYS))
async def test_a_write_is_the_receiving_servers_decision(
    db_session_factory: Sessions, journey: str
) -> None:
    """The relay forwards every `tools/call`, a write included, with the caller's claims,
    and refuses none for its shape: the receiver decides. This one lets a person's turn
    holding its grant write on its first call, signed `wake: turn`, and refuses a run, a
    queued turn, a report, a helper and an agent chat."""
    factory = db_session_factory
    built = await _world(factory, journey)
    now = dt.datetime.now(dt.UTC)
    sent = await _send(factory, built, ALL, clock=lambda: now, receiver=_Writes)
    expected = await _every(factory, journey, built, now)
    status = 200 if journey in _WRITERS else 403
    assert sent == dataclasses.replace(expected, status=status), journey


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
    committing_sessionmaker: Sessions, turn: str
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
    key = generate_signing_key()
    upstream = _Listing(key)
    with structlog.testing.capture_logs() as logs:
        async with _relay(factory, upstream, key, turn_wait=SLOW) as client:
            listing = asyncio.create_task(_post(client, token, _LIST))
            await asyncio.sleep(0.05)  # the provider lists first
            if turn == "a person's message":
                await _chat_session(factory, person, "thread-1", grant=grant, mapping_id=mapping_id)
            else:
                await _continuation(factory, person, thread="thr-1", mapping_id=mapping_id)
            response = await listing
    assert response.status_code == 200, "answered once the turn holds the session"
    assert upstream.requests[0].content == (
        b'{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}'
    ), "a pending listing reaches the receiver with its original bytes"
    tools = [tool["name"] for tool in response.json()["result"]["tools"]]
    signed = _identity(upstream.requests[0], key)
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
    async with _relay(
        factory, _Upstream(), generate_signing_key(), turn_wait=wait,
        sessions=sessions,  # type: ignore[arg-type]
    ) as client:  # fmt: skip
        response = await _post(client, token, _LIST)
    assert response.status_code == 503, "the turn never came: a retry"
    gaps = [later - earlier for earlier, later in zip(looked, looked[1:], strict=False)]
    assert len(looked) >= 3 and min(gaps) >= 0.015, f"a pause before each look again: {gaps}"
