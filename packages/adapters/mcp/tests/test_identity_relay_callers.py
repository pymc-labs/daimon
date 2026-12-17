"""The relay reads who a call comes from (`daimon.core.caller`) as it always has.

Every kind of caller the relay recognises is signed and stamped here in full, with and
without the server's claim settings. Two cases move the clock while a call is checked:
a routine's fire is judged at the time its row is read, every other check at the time the
relay reads once the session's turn is found. The requester stamp reads the routine again,
and the wait for a turn not written yet pauses before each look after the first.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import dataclasses
import datetime as dt
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

import pytest
from daimon.adapters.mcp.identity_relay import TurnWait
from daimon.core.audience_facts import RoomFacts
from daimon.core.config import SignedIdentityServer
from daimon.core.mcp_identity import (
    TOKEN_TTL,
    IdentityClaims,
    IdentitySigner,
    RelayBinding,
    SigningKey,
    generate_signing_key,
    routine_destination_key,
    routine_revision,
)
from daimon.core.stores.audience_facts import StoredRoom
from daimon.core.stores.domain import Role, helper_thread_key
from daimon.core.stores.routines import get_routine
from daimon.core.stores.turn_origins import bind_origin_session, create_origin
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_identity_relay import (
    _LIST,
    OWNER,
    SERVER,
    _chat_session,
    _dm_fire,
    _identity,
    _owner,
    _Person,
    _person,
    _post,
    _relay,
    _routine,
    _sent_meta,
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

Sessions = async_sessionmaker[AsyncSession]
#: A server that signs every caller the relay recognises and stamps the requester.
ALL = SERVER.model_copy(
    update={
        "wake_claims": True,
        "routine_claims": True,
        "dm_routine_claims": True,
        "requester_meta": True,
    }
)
#: The same server with none of its claim settings.
PLAIN = SERVER.model_copy(update={"requester_meta": True})
#: The timer's thread under `chan-1`.
TIMER_THREAD = "chan-1-thr"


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
    token, _ = await _chat_session(factory, person, "chan-1", grant="g-1")
    return _Journey(person, token)


async def _grantless_turn(factory: Sessions) -> _Journey:
    """The same turn on a session with no grant: found as its thread's one running turn."""
    person = await _person(factory)
    token, _ = await _chat_session(factory, person, "chan-1")
    return _Journey(person, token)


async def _helper_turn(factory: Sessions) -> _Journey:
    """A turn another agent asked for in `chan-1`, holding its own session's grant."""
    person = await _person(factory)
    token, _ = await _chat_session(
        factory, person, helper_thread_key("chan-1", "agent_a"), turn=False, grant="g-help"
    )
    now = dt.datetime.now(dt.UTC)
    async with factory() as db, db.begin():
        origin = await create_origin(
            db, tenant_id=person.tenant_id, account_id=person.account_id, platform="discord",
            parent_channel_id="chan-1", thread_id="chan-1", responder_ma_agent_id="agent_a",
            responder_name="Helper", configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER,
            expires_at=now + dt.timedelta(hours=1), now=now, sender_foreign=False,
            shared_channel=False, platform_channel_id="chan-1", helper_of=uuid.uuid4(),
        )  # fmt: skip
        await bind_origin_session(
            db, origin_id=origin.id, chat_session_id="g-help", human_invocation=False
        )
    return _Journey(person, token)


async def _timer(factory: Sessions) -> _Journey:
    """A timer's turn running in its thread under `chan-1`."""
    person = await _person(factory)
    token = await _continuation(factory, person, thread=TIMER_THREAD, parent="chan-1")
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


_JOURNEYS: dict[str, Callable[[Sessions], Awaitable[_Journey]]] = {
    "person's turn": _persons_turn,
    "turn with no grant": _grantless_turn,
    "helper's turn": _helper_turn,
    "timer": _timer,
    "watch report in its new thread": _report_in_new_thread,
    "watch report in its owner's DM": _report_in_dm,
    "channel routine": _channel_routine,
    "DM routine": _dm_routine,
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


async def _send(
    factory: Sessions,
    journey: _Journey,
    server: SignedIdentityServer,
    *,
    clock: Callable[[], dt.datetime],
    signed: _AfterSigning | None = None,
) -> _Sent:
    """One tool call through the relay: its status, the claims it signed and the requester
    fields it forwarded. The token's own id is checked and left out. With `signed`, the
    relay reads and signs through it."""
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(
        factory, upstream, key, server, clock=clock,
        sessions=signed.sessions if signed else None,  # type: ignore[arg-type]
        signer=signed.signer(key) if signed else None,
    ) as client:  # fmt: skip
        response = await _post(client, journey.token, _tool_call())
    (sent,) = upstream.requests
    claims = _identity(sent, key)
    jti = claims.pop("jti")
    assert isinstance(jti, str) and len(jti) == 32, "every token has its own id"
    return _Sent(response.status_code, claims, _sent_meta(sent))


def _base(journey: _Journey, now: dt.datetime) -> dict[str, object]:
    """The claims every call here signs: the server, the agent, the name its turn answers
    under, and the workspace."""
    issued = int(now.timestamp())
    return {
        "iss": SERVER.issuer,
        "aud": SERVER.audience,
        "iat": issued,
        "exp": issued + int(TOKEN_TTL.total_seconds()),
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
        "rev": routine_revision(row, workspace="discord:guild-1"),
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

#: What each caller signs beyond `_base`, with every claim setting (`ALL`) and with none
#: (`PLAIN`), and the requester fields both forward. With every setting a routine's run also
#: signs its id and revision (`_routine_claims`); only the channel routine here has a name.
_EXPECTED: dict[str, tuple[dict[str, object], dict[str, object], dict[str, object], bool]] = {
    "person's turn": (
        {**_PERSON, "wake": "turn"},
        _PERSON,
        {"requester_platform_user_id": "user-1", "requester_kind": "person",
         "requester_conversation": _CHANNEL_1},
        False,
    ),
    "turn with no grant": (
        _PERSON,
        _PERSON,
        {"requester_platform_user_id": "user-1", "requester_kind": "person",
         "requester_conversation": _CHANNEL_1},
        False,
    ),
    "helper's turn": (
        {"sub": "discord:user-1", "channel": "chan-1", "room": "team"},
        {"sub": "discord:user-1", "channel": "chan-1", "room": "team"},
        {"requester_platform_user_id": "user-1", "requester_kind": "routine",
         "requester_conversation": _CHANNEL_1},
        False,
    ),
    "timer": (
        {"channel": TIMER_THREAD, "room": "narrow", "wake": "timer"},
        {"sub": "discord:user-1", "channel": TIMER_THREAD, "room": "narrow"},
        {"requester_platform_user_id": "user-1", "requester_kind": "routine",
         "requester_conversation": _thread(TIMER_THREAD, "chan-1")},
        False,
    ),
    "watch report in its new thread": (
        {"channel": NEW_THREAD, "room": "narrow", "wake": "watch_report"},
        {"sub": "discord:user-1", "channel": NEW_THREAD, "room": "narrow"},
        {"requester_platform_user_id": "user-1", "requester_kind": "routine",
         "requester_conversation": _thread(NEW_THREAD, REPORT_PARENT)},
        False,
    ),
    "watch report in its owner's DM": (
        {"sub": "discord:user-1", "channel": "555", "room": "dm", "wake": "watch_report"},
        {"sub": "discord:user-1"},
        {"requester_platform_user_id": "user-1", "requester_kind": "routine",
         "requester_conversation": _UNOPENED_DM},
        False,
    ),
    "channel routine": (
        {"agent_name": "Agent A", "channel": "chan-1", "room": "team",
         "owner": "discord:user-1", "routine_name": "Digest"},
        {"agent_name": "Agent A"},
        {"requester_platform_user_id": "user-1", "requester_kind": "routine",
         "requester_conversation": _CHANNEL_1},
        True,
    ),
    "DM routine": (
        {"sub": f"discord:{OWNER}", "channel": "555", "room": "dm"},
        {"sub": f"discord:{OWNER}"},
        {"requester_platform_user_id": OWNER, "requester_kind": "routine",
         "requester_conversation": _UNOPENED_DM},
        True,
    ),
}  # fmt: skip


@pytest.mark.parametrize("server", ["every claim setting", "no claim setting"])
@pytest.mark.parametrize("journey", list(_JOURNEYS))
async def test_legacy_relay_matches_before(
    db_session_factory: Sessions, journey: str, server: str
) -> None:
    """Each caller signs and stamps exactly what it did before its checks moved to core."""
    factory = db_session_factory
    built = await _world(factory, journey)
    now = dt.datetime.now(dt.UTC)
    every, plain, meta, routine = _EXPECTED[journey]
    sent = await _send(factory, built, ALL if server == "every claim setting" else PLAIN,
                       clock=lambda: now)  # fmt: skip
    expected = _base(built, now)
    if server == "every claim setting":
        expected |= every | (await _routine_claims(factory, built) if routine else {})
    else:
        expected |= plain
    assert sent == _Sent(200, expected, meta), f"{journey}, {server}: as before"


def _plain(journey: str, built: _Journey, now: dt.datetime) -> _Sent:
    """What `journey` signs and stamps with no claim setting, at `now`."""
    _, plain, meta, _ = _EXPECTED[journey]
    return _Sent(200, _base(built, now) | plain, meta)


async def _every(factory: Sessions, journey: str, built: _Journey, now: dt.datetime) -> _Sent:
    """What `journey` signs and stamps with every claim setting, at `now`."""
    every, _, meta, routine = _EXPECTED[journey]
    routine_claims = await _routine_claims(factory, built) if routine else {}
    return _Sent(200, _base(built, now) | every | routine_claims, meta)


@pytest.mark.parametrize("journey", ["channel routine", "DM routine"])
async def test_execution_expiring_during_lookup_matches_before(
    db_session_factory: Sessions, journey: str
) -> None:
    """The relay reads its clock before it looks anything up; a routine's fire is judged at
    the time its row is read. A fire that ends in between signs no routine claim: the call
    signs what it signs with no claim setting."""
    factory = db_session_factory
    built = await _world(factory, journey)
    read = dt.datetime.now(dt.UTC) - dt.timedelta(minutes=1)
    live = await _send(factory, built, ALL, clock=lambda: read)
    assert live == await _every(factory, journey, built, read), "a live fire signs its routine"
    await _sql(
        factory,
        "UPDATE lead_intake_executions SET expires_at = :at",
        at=dt.datetime.now(dt.UTC) - dt.timedelta(seconds=30),
    )
    ended = await _send(factory, built, ALL, clock=lambda: read)
    assert ended == _plain(journey, built, read), f"{journey}: the fire ended before it was read"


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
    signs what it signs with no claim setting."""
    factory = db_session_factory
    built = await _world(factory, journey)
    checked = dt.datetime.now(dt.UTC)
    looked = checked - dt.timedelta(minutes=1)

    def clock() -> Callable[[], dt.datetime]:
        times = iter([looked])
        return lambda: next(times, checked)

    running = await _send(factory, built, ALL, clock=clock())
    assert running == await _every(factory, journey, built, checked), "nothing ended yet"
    await _sql(factory, _ENDS[journey], at=looked + dt.timedelta(seconds=30))
    ended = await _send(factory, built, ALL, clock=clock())
    assert ended == _plain(journey, built, checked), f"{journey}: ended after the look"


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
