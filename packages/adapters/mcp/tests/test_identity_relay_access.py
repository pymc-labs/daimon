"""Room authorization at the identity relay, through real session and routine credentials."""

from __future__ import annotations

import asyncio
import json
import uuid
from typing import Literal

import httpx
import pytest
from daimon.core.agent_chat_requester import EarlierTurn, record_driver
from daimon.core.audience_facts import RoomFacts
from daimon.core.lead_intake_execution import lane_grant
from daimon.core.mcp_identity import RelayBinding, generate_signing_key
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.session_settle_state import SessionProvenance
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.turn_hold import TurnHold
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_identity_relay import (
    _BEARERS,
    BEARER_SERVER,
    OWNER,
    QUICK,
    SERVER,
    SLOW,
    _agent_chat,
    _chat_session,
    _dm_fire,
    _owner,
    _Person,
    _person,
    _post,
    _relay,
    _routine,
    _start_turn,
    _token,
    _tool_call,
    _Upstream,
)
from .test_identity_relay_room import BY_MARK, CONTAINED, TEAM, _facts, _routine_token
from .test_identity_relay_workflow import _person as _workflow_person
from .test_identity_relay_workflow import _running

type Sessions = async_sessionmaker[AsyncSession]


class _UpstreamWithoutTools(_Upstream):
    def handle(self, request: httpx.Request) -> httpx.Response:
        assert json.loads(request.content)["method"] in {
            "initialize",
            "ping",
            "notifications/initialized",
        }
        return super().handle(request)


_CATALOGUE = {"tools": [{"name": "send", "inputSchema": {"type": "object"}}]}


class _UpstreamWithTools(_Upstream):
    def handle(self, request: httpx.Request) -> httpx.Response:
        response = super().handle(request)
        if json.loads(request.content)["method"] == "tools/list":
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": _CATALOGUE})
        return response


async def _switch(factory: Sessions, person: _Person, key: str, value: str) -> None:
    async with factory.begin() as session:
        await set_feature_value(
            session, tenant_id=person.tenant_id, target=FeatureTarget("workspace"),
            key=key, value=value, set_by=None, surface="cli",
        )  # fmt: skip


def _rpc(method: str) -> str:
    return json.dumps({"jsonrpc": "2.0", "id": 1, "method": method})


async def _expect(client: httpx.AsyncClient, token: str, *, closed: bool) -> None:
    listing = await _post(client, token, _rpc("tools/list"))
    call = await _post(client, token, _tool_call())
    assert listing.status_code == call.status_code == 200
    if closed:
        assert listing.json()["result"] == {"tools": []}
        assert call.json()["result"] == {
            "isError": True,
            "content": [{"type": "text", "text": "This connector tool can't run here."}],
        }
        other = await _post(client, token, _rpc("resources/list"))
        assert other.json()["error"]["code"] == -32601
    else:
        assert listing.json()["result"] == call.json()["result"] == {}
    assert (await _post(client, token, _rpc("initialize"))).json()["result"] == {}


async def _subject(
    db: AsyncSession, factory: Sessions, case: str
) -> tuple[Sessions, _Person, str, str]:
    if case in {"step", "step-thread", "private-step"}:
        placement = (
            {"memory": "personal"}
            if case == "private-step"
            else {"at": "756"}
            if case == "step-thread"
            else {"at": "home"}
        )
        world, run, lane = await _running(db, placement)
        person = _workflow_person(world)
        token = await _token(
            world.sm,
            person,
            RelayBinding(
                "helper",
                workflow_run_id=run,
                owner=OWNER,
                execution=lane_grant(run, lane),
                dm_channel="777" if case == "private-step" else None,
            ),
        )
        return world.sm, person, token, "555"

    person = await (_owner(factory) if case == "private-routine" else _person(factory))
    if case == "private-routine":
        _, token, _ = await _dm_fire(factory, person)
    elif case in {
        "routine",
        "routine-thread",
        "no-parent",
        "missing-destination",
        "no-destination",
    }:
        if case in {"routine-thread", "no-parent"}:
            parent = "chan-1" if case == "routine-thread" else None
            routine = await _routine(
                factory,
                person,
                destination_kind="thread",
                destination_id="thread",
                channel_id=parent,
            )
            destination = f"thread:thread:{parent or ''}"
        elif case == "no-destination":
            routine = await _routine(factory, person)
            destination = "none"
        else:
            routine = await _routine(
                factory, person, destination_kind="channel", destination_id="chan-1"
            )
            destination = "channel:chan-1:" if case == "routine" else None
        token = await _routine_token(
            factory, person, routine, owner="user-1", destination=destination
        )
    elif case == "agent-chat":
        token = await _agent_chat(factory, person, signed_in=True)
    elif case == "creation":
        await record_driver(
            factory, managed_session_id="opening-session",
            provenance=SessionProvenance(
                grant="opening", channel_id=None, account_id=person.account_id
            ),
            signed_in_person=True, session_status=None, earlier=EarlierTurn(open=False),
            new_session=True,
        )  # fmt: skip
        token = await _token(factory, person, RelayBinding("Agent A", chat_grant="opening"))
    elif case.startswith("unplaced"):
        token = await _token(factory, person, RelayBinding("Agent A"))
    else:
        thread = (
            "dm:private"
            if case == "private"
            else "thread"
            if case.startswith("thread")
            else "chan-1"
        )
        token, _ = await _chat_session(
            factory, person, thread, dm=case == "private", channel="chan-1"
        )
    return factory, person, token, "chan-1"


@pytest.mark.parametrize("auth", ["signed", "bearer"])
@pytest.mark.parametrize(
    ("case", "spaces", "mode", "facts", "closed"),
    [
        (case, spaces, "on", BY_MARK, spaces == "on")
        for case in ("chat", "routine", "step")
        for spaces in ("on", "off")
    ]
    + [
        ("chat", "on", "on", None, True),
        ("chat", "on", "on", CONTAINED, True),
        ("chat", "on", "on", TEAM, False),
        ("chat", "on", "shadow", BY_MARK, False),
        ("chat", "on", "off", BY_MARK, False),
        *[
            (case, "on", "on", BY_MARK, True)
            for case in (
                "no-parent",
                "missing-destination",
                "thread-indexed",
                "thread-unindexed",
                "routine-thread",
                "step-thread",
            )
        ],
        *[
            (case, "on", "on", BY_MARK, False)
            for case in (
                "private",
                "private-routine",
                "private-step",
                "agent-chat",
                "creation",
                "no-destination",
                "unplaced-agent-page",
                "unplaced-watch-creation",
            )
        ],
    ],
)
async def test_room_credentials_at_the_identity_relay(
    db_session: AsyncSession,
    db_session_factory: Sessions,
    auth: Literal["signed", "bearer"],
    case: str,
    spaces: str,
    mode: str,
    facts: RoomFacts | None,
    closed: bool,
) -> None:
    factory, person, token, room = await _subject(db_session, db_session_factory, case)
    await _switch(factory, person, "spaces", spaces)
    await _switch(factory, person, "audience_hold", mode)
    rooms = {room: facts} if facts is not None else {"another-room": TEAM}
    if case == "thread-indexed":
        rooms["thread"] = TEAM
    await _facts(factory, person, rooms)
    upstream = _UpstreamWithoutTools() if closed else _Upstream()
    server = (
        SERVER
        if auth == "signed"
        else BEARER_SERVER.model_copy(
            update={"requester_meta": False, "agents": ("Agent A", "helper")}
        )
    )
    async with _relay(
        factory, upstream, generate_signing_key(), server, bearers=_BEARERS, turn_wait=SLOW
    ) as client:
        await _expect(client, token, closed=closed)


@pytest.mark.parametrize("auth", ["signed", "bearer"])
async def test_a_session_whose_room_never_appears_is_told_to_retry(
    committing_sessionmaker: Sessions, auth: str
) -> None:
    # The limit can end inside a query, which costs that request its own pooled connection.
    factory = committing_sessionmaker
    person = await _person(factory)
    await _switch(factory, person, "spaces", "on")
    await _switch(factory, person, "audience_hold", "on")
    token = await _token(factory, person, RelayBinding("Agent A", session_key=uuid.uuid4()))
    server = SERVER if auth == "signed" else BEARER_SERVER
    upstream = _UpstreamWithoutTools()
    async with _relay(
        factory, upstream, generate_signing_key(), server, bearers=_BEARERS, turn_wait=QUICK
    ) as client:
        listing = await _post(client, token, _rpc("tools/list"))
        assert (listing.status_code, listing.headers.get("retry-after")) == (503, "5")
        call = await _post(client, token, _tool_call())
    assert call.json()["result"]["isError"]
    assert upstream.requests == []


@pytest.mark.parametrize(
    ("auth", "place"),
    [(auth, place) for auth in ("signed", "bearer") for place in ("team", "private", "marked")]
    + [("bearer", "bound-turn")],
)
async def test_a_new_session_lists_tools_after_its_room_is_written(
    committing_sessionmaker: Sessions, auth: str, place: str
) -> None:
    factory = committing_sessionmaker
    person = await _person(factory)
    await _switch(factory, person, "spaces", "on")
    await _switch(factory, person, "audience_hold", "on")
    await _facts(factory, person, {"chan-1": TEAM if place in {"team", "bound-turn"} else BY_MARK})
    mapping = uuid.uuid4()
    grant = "g-opening" if place == "bound-turn" else None
    token = await _token(factory, person, RelayBinding("Agent A", session_key=mapping, grant=grant))
    server = SERVER if auth == "signed" else BEARER_SERVER
    upstream = _UpstreamWithoutTools() if place == "marked" else _UpstreamWithTools()
    room_read = asyncio.Event()
    lookups = 0

    def observe(_conn: object, _cursor: object, statement: str, *_: object) -> None:
        nonlocal lookups
        if statement.startswith("SELECT thread_sessions.id"):
            lookups += 1
            if lookups == (1 if auth == "signed" else 2):
                room_read.set()

    engine = factory.kw["bind"].sync_engine
    event.listen(engine, "after_cursor_execute", observe)
    try:
        async with (
            _relay(
                factory, upstream, generate_signing_key(), server, bearers=_BEARERS,
                turn_wait=SLOW,
            ) as client,
            asyncio.TaskGroup() as tasks,
        ):  # fmt: skip
            listing = tasks.create_task(_post(client, token, _rpc("tools/list")))
            await asyncio.wait_for(room_read.wait(), timeout=5)
            async with factory.begin() as session:
                if place == "bound-turn":
                    await _start_turn(session, person, "chan-1", grant=grant)
                else:
                    await create_thread_session(
                        session, id=mapping, tenant_id=person.tenant_id, platform="discord",
                        thread_id="dm:private" if place == "private" else "chan-1",
                        account_id=person.account_id, ma_session_id="session-new",
                        ma_agent_id="agent_a", channel_id="chan-1",
                    )  # fmt: skip
    finally:
        event.remove(engine, "after_cursor_execute", observe)
    response = listing.result()
    assert response.status_code == 200
    assert response.json()["result"] == ({"tools": []} if place == "marked" else _CATALOGUE)
    assert len(upstream.requests) == (0 if place == "marked" else 1)
    # A bearer turn looks for the room twice before the row is written. The row lands after
    # the second `thread_sessions` read, so the third read is what finds a session's room. A
    # bound turn's room is its turn row, read right after that same lookup's session read:
    # the lookup that was already running can find it, and no third read is needed.
    assert lookups >= (2 if auth == "signed" or place == "bound-turn" else 3)


@pytest.mark.parametrize("disabled", ["spaces", "audience_hold"])
async def test_an_unwritten_bearer_session_waits_only_while_rooms_can_close(
    db_session_factory: Sessions, disabled: str
) -> None:
    factory = db_session_factory
    person = await _person(factory)
    for key in ("spaces", "audience_hold"):
        await _switch(factory, person, key, "off" if key == disabled else "on")
    token = await _token(factory, person, RelayBinding("Agent A", session_key=uuid.uuid4()))
    upstream = _UpstreamWithTools()
    async with _relay(
        factory, upstream, None, BEARER_SERVER, bearers=_BEARERS, turn_wait=QUICK
    ) as client:
        response = await _post(client, token, _rpc("tools/list"))
    if disabled == "spaces":
        # The room is not known yet, and it may be one that closes: try again, never an empty list.
        assert (response.status_code, response.headers["retry-after"]) == (503, "5")
        assert upstream.requests == []
        return
    assert response.status_code == 200
    assert response.json()["result"] == _CATALOGUE
    assert len(upstream.requests) == 1


async def test_a_closed_room_does_not_forward_a_batch_with_a_non_object(
    db_session_factory: Sessions,
) -> None:
    factory = db_session_factory
    person = await _person(factory)
    await _switch(factory, person, "spaces", "on")
    await _switch(factory, person, "audience_hold", "on")
    await _facts(factory, person, {"chan-1": BY_MARK})
    token, _ = await _chat_session(factory, person, "chan-1", channel="chan-1")
    upstream = _Upstream()
    ping = json.loads(_rpc("ping"))
    async with _relay(factory, upstream, generate_signing_key()) as client:
        assert (await _post(client, token, json.dumps([ping]))).status_code == 200
        response = await _post(client, token, json.dumps([ping, 42]))
    assert response.status_code == 200
    assert response.json() == [{"jsonrpc": "2.0", "id": 1, "result": {}}]
    assert len(upstream.requests) == 1


@pytest.mark.parametrize("held", ["outsider", "staff", "no"])
async def test_a_live_identity_credential_follows_the_spaces_switch(
    db_session_factory: Sessions,
    held: str,
) -> None:
    factory = db_session_factory
    person = await _person(factory)
    token, mapping = await _chat_session(factory, person, "chan-1", channel="chan-1")
    if held != "no":
        token = await _token(
            factory,
            person,
            RelayBinding("Agent A", mapping),
            TurnHold("discord", "chan-1", client=held == "outsider"),
        )
    await _switch(factory, person, "audience_hold", "on")
    await _facts(factory, person, {"chan-1": BY_MARK})
    upstream = _Upstream()
    async with _relay(factory, upstream, generate_signing_key()) as client:
        for spaces in ("off", "on", "off"):
            await _switch(factory, person, "spaces", spaces)
            before = len(upstream.requests)
            if held == "outsider":
                assert (await _post(client, token, _tool_call())).status_code == 403
            else:
                result = (await _post(client, token, _tool_call())).json()["result"]
                assert result.get("isError", False) is (spaces == "on")
            assert len(upstream.requests) - before == int(held != "outsider" and spaces == "off")


async def test_a_plain_bearer_server_gets_the_same_request_with_a_room_routine_binding(
    db_session: AsyncSession,
    db_session_factory: Sessions,
) -> None:
    factory = db_session_factory
    _, person, bound, room = await _subject(db_session, factory, "routine")
    unplaced = await _token(factory, person, RelayBinding("Agent A"))
    await _switch(factory, person, "audience_hold", "on")
    await _switch(factory, person, "spaces", "on")
    await _facts(factory, person, {room: TEAM})
    server = BEARER_SERVER.model_copy(update={"requester_meta": False})
    upstream = _Upstream()
    async with _relay(factory, upstream, None, server, bearers=_BEARERS) as client:
        for token in (unplaced, bound):
            assert (await _post(client, token, _tool_call())).status_code == 200
    old, new = upstream.requests
    assert (new.method, new.url, new.headers, new.content) == (
        old.method,
        old.url,
        old.headers,
        old.content,
    )
