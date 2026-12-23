"""Room authorization at the identity relay, through real session and routine credentials."""

from __future__ import annotations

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
from daimon.core.turn_hold import TurnHold
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_identity_relay import (
    _BEARERS,
    BEARER_SERVER,
    OWNER,
    SERVER,
    _agent_chat,
    _chat_session,
    _dm_fire,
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
    elif case == "gone":
        token = await _token(factory, person, RelayBinding("Agent A", session_key=uuid.uuid4()))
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
                "gone",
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
        factory, upstream, generate_signing_key(), server, bearers=_BEARERS
    ) as client:
        if case == "gone" and auth == "signed":
            # A vanished session cannot initialize, but a tool call or list still gets
            # the room refusal after the signed relay has checked for its session.
            assert (await _post(client, token, _rpc("tools/list"))).json()["result"] == {
                "tools": []
            }
            assert (await _post(client, token, _tool_call())).json()["result"]["isError"]
        else:
            await _expect(client, token, closed=closed)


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
