"""A data server as a connection answers what the address an agent has today answers, and no
place opens more of it."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from aiohttp import web
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core import door_routine
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.caller_proof import REFUSE_NO_ELIGIBLE_SPACE
from daimon.core.config import McpIdentitySettings, Settings
from daimon.core.connections import declared, review
from daimon.core.connections.agent_use import OFF
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.mcp_identity import encode_seed
from daimon.core.routine_approval import revision_now
from daimon.core.session_seal import origin_stamp
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import connection_approvals, connections
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.routines import create_routine
from daimon.core.stores.spaces import put_named_spaces
from daimon.core.turn_hold import TurnHold
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.builders import new_routine_execution
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from pydantic import SecretStr
from sqlalchemy import text

from packages.core.tests.conftest import origin_clock as origin_clock
from packages.core.tests.test_door_decision import (
    AGENT_PATH,
    SECRET,
    SESSION_PATH,
    _issue_read_credential,
)
from packages.core.tests.test_door_decision import read_setup as read_setup
from packages.core.tests.test_signed_evidence import (
    AGENT,
    ASKER,
    GENERAL,
    OTHER,
    TEAM,
    THREAD,
    VR,
    _at,
    _ordinary,
    _stored_change,
)
from packages.core.tests.test_signed_evidence import certified_room as certified_room
from packages.core.tests.test_signed_evidence import sessions as sessions

from .test_door_relay import (
    CALL,
    PATH,
    PRIVATE_ERROR,
    PRIVATE_RESULT,
    RESULT,
    _json_reply,
)
from .test_door_relay import signed_call as signed_call
from .test_door_relay import wire as wire
from .test_personal_decision import evidence_time as evidence_time

TOOLS = [
    {"name": name, "description": f"What {name} does", "inputSchema": {"type": "object"}}
    for name in ("read", "summary")
]
LISTING = json.dumps({"jsonrpc": "2.0", "id": 1, "result": {"tools": TOOLS}}).encode()
STEP_TOOLS = {
    "summary": {"kind": "read", "description": "Sum up.", "input_schema": {"type": "object"}}
}


@dataclass
class Both:
    """The same turn's two ways to the server: its address, and its connection."""

    setup: Any
    wire: Any
    token: str
    settings: Settings
    client: Any
    id: UUID
    """The connection's."""
    app: Any = None

    def start(self) -> None:
        self.app = create_mcp_app(
            settings=self.settings, sessionmaker=self.setup.sessions, anthropic=self.client
        )

    async def address(
        self, tool: str = "read", reply: Any = None, *, listing: bool = False
    ) -> dict[str, Any]:
        self.wire.replies.extend([_list_or(reply)] * 2)
        call = CALL | {"params": CALL["params"] | {"name": tool}}
        if listing:
            call = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
        transport = httpx.ASGITransport(app=self.app)
        async with httpx.AsyncClient(transport=transport, base_url="https://app.example") as http:
            headers = {"authorization": f"Bearer {self.token}"}
            answer = (await http.post(PATH, headers=headers, json=call)).json()
        self.wire.replies.clear()
        if "error" in answer:
            text = {"type": "text", "text": answer["error"]["message"]}
            return {"content": [text], "isError": True}
        return {"isError": False} | answer["result"]

    async def connection(self, tool: str = "read", reply: Any = None) -> dict[str, Any]:
        self.wire.replies.extend([_list_or(reply)] * 2)
        arguments = {"connection": "tools", "arguments": CALL["params"]["arguments"], "tool": tool}
        answer = await self.daimon("use_tool", **arguments)
        self.wire.replies.clear()
        return answer

    async def daimon(self, name: str, **arguments: object) -> dict[str, Any]:
        reply: Any = await call_mcp_tool(self.app, token=self.token, name=name, arguments=arguments)
        return reply["result"]

    def sent(self) -> list[str]:
        """The tools the server was called for since the last look."""
        calls = [e["params"]["name"] for e, *_ in self.wire.calls if e["method"] == "tools/call"]
        self.wire.calls.clear()
        return calls


def _list_or(reply: Any) -> Any:
    """The server's list where it is asked for it, else `reply`."""

    async def answer(request: Any) -> Any:
        if (await request.json())["method"] == "tools/list":
            return _json_reply(LISTING)
        return await reply(request) if callable(reply) else reply

    return answer


def _reply(body: bytes, *, connection: bool = False) -> Any:
    """What the server says to a call, whose number is the caller's own."""
    return _json_reply(body.replace(b'"id":9', b'"id":1') if connection else body)


async def _on(db: Any, tenant: Any, key: str, target: FeatureTarget, *, value: str = "on") -> None:
    await set_feature_value(
        db, tenant_id=tenant, target=target, key=key, value=value, set_by=None, surface="cli"
    )


@pytest.fixture
async def both(evidence_time: None, signed_call: Any, read_setup: Any, wire: Any) -> Both:
    setup, settings = read_setup, signed_call.settings
    settings.mcp_identity.signing_key = SecretStr(encode_seed(wire.signing_key))
    settings.features["mcp_connector_relay"] = "on"
    await declared.refresh(setup.sessions, settings.mcp_identity)
    tenant = setup.room.tenant_id
    async with setup.sessions.begin() as db:
        await _on(db, tenant, "connections", FeatureTarget("workspace"))
        await _on(db, tenant, "agent_connections", FeatureTarget("agent", agent_id=AGENT))
        (conn,) = await connections.list_connections(db, tenant_id=tenant)
        read = {"annotations": {"readOnlyHint": True}}
        await review.note_listing(db, conn, [tool | read for tool in TOOLS])
        for tool in TOOLS:
            await connections.set_level(
                db, tenant_id=tenant, connection_id=conn.id, name=tool["name"], level="full"
            )
        issued = await _issue_read_credential(
            db,
            setup.issued.facts.authority,
            now=datetime.now(UTC),
            session_kind=setup.issued.credential.session_kind,
        )
    setup.issued = issued
    router = MARouter()
    router.add("GET", r"/v1/agents$", lambda *_: list_response([setup.saved]))
    router.add("GET", AGENT_PATH, lambda *_: httpx.Response(200, json=setup.saved))
    router.add("GET", SESSION_PATH, lambda *_: httpx.Response(200, json=setup.effective))
    client = build_fake_anthropic(router.dispatch)
    both = Both(setup, wire, issued.token, settings, client, conn.id)
    both.start()
    return both


async def _broken(_request: Any) -> Any:
    return web.Response(status=500)


IN_BOTH = pytest.mark.parametrize(
    "read_setup", [None, "private"], indirect=True, ids=["room", "private"]
)
FAILED = (
    b'{"jsonrpc":"2.0","id":9,"result":{"content":[{"type":"text","text":"no"}],"isError":true}}'
)


@IN_BOTH
@pytest.mark.parametrize(
    "body", [RESULT, PRIVATE_RESULT, FAILED, PRIVATE_ERROR, b"{}", None],
    ids=["answer", "private-fields", "failed", "ask-again", "unreadable", "down"],
)  # fmt: skip
async def test_the_connection_answers_what_the_address_answers(
    both: Both, body: bytes | None
) -> None:
    old = await both.address(reply=_reply(body) if body else _broken)
    assert both.sent() == ["read"]
    new = await both.connection(reply=_reply(body, connection=True) if body else _broken)
    assert both.sent() == ["read"]
    assert new == old


async def test_the_app_reads_the_room_from_discord_itself_once_for_both_doors(both: Both) -> None:
    """The app's own reader asks Discord about its configured servers only, and the personal
    door joins a scan that is running."""
    discord, shared = both.setup.discord, []

    async def also_personal(request: Any) -> Any:
        if "limit" not in request.url.params:
            return None  # one person looked up, not a scan of the room's readers
        reader = both.app.state.decide_personal.keywords["discord"]
        shared.append(asyncio.create_task(discord.observe(reader=reader)))
        await asyncio.sleep(0)
        return httpx.Response(403, json={"code": 50013})

    discord.server.hooks["members"] = also_personal
    both.settings.environment.name = "staging"
    assert (await both.connection())["content"][0]["text"] == REFUSE_NO_ELIGIBLE_SPACE
    assert discord.bot_reads == 0, "a lane bot reads only its configured servers"

    both.settings.environment.name = ""
    assert (await both.connection())["content"][0]["text"] == REFUSE_NO_ELIGIBLE_SPACE
    assert await asyncio.gather(*shared) == ["bot_refused"]
    assert discord.bot_reads == 1
    assert {discord.server.reads[part] for part in ("guild", "channels", "threads")} == {1}
    assert both.sent() == [] and await both.setup.stored() == (None, None)


async def test_a_credential_revoked_during_a_read_gets_no_answer(both: Both) -> None:
    async def revoke(_request: Any) -> Any:
        await both.setup.change_token(revoked_at=datetime.now(UTC))
        return _reply(RESULT, connection=True)

    answer = await both.connection(reply=revoke)
    assert answer["isError"] and "28" not in json.dumps(answer), "what was read is withheld"
    assert both.sent() == ["read"]
    transport = httpx.ASGITransport(app=both.app)
    async with httpx.AsyncClient(transport=transport, base_url="https://app.example") as http:
        headers = {"authorization": f"Bearer {both.token}"}
        for path in ("/mcp", PATH):
            assert (await http.post(path, headers=headers, json=CALL)).status_code == 401
    assert both.sent() == [] and await both.setup.stored() == (None, None)


@pytest.mark.parametrize("read_setup", [None, True], indirect=True, ids=["reads", "with-change"])
@pytest.mark.parametrize("tool", ["read", "summary", "revise", "invented"])
async def test_each_tool_is_open_on_the_connection_only_where_it_is_on_the_address(
    both: Both, tool: str
) -> None:
    both.wire.replies.append(_list_or(None))
    listed = json.dumps(await both.daimon("find_tools", query=f"What {tool} does"))
    await both.address(tool, _reply(RESULT))
    old = both.sent()
    new = await both.connection(tool, _reply(RESULT, connection=True))
    assert both.sent() == old == ([tool] if tool in ("read", "summary") else [])
    assert (tool in listed) is bool(old)
    assert bool(new.get("isError")) is not bool(old)


async def _summary_for_a_step(both: Both) -> None:
    """The operator keeps `summary` for a workflow's contained step; its saved row stays."""
    door = both.settings.mcp_identity.doors[0].door.model_dump(mode="json")
    tools = [each for each in door["tools"] if each[0] != "summary"]
    await _declared(both, door=door | {"tools": tools, "step_tools": STEP_TOOLS})


@IN_BOTH
async def test_a_steps_tool_is_open_on_neither(both: Both) -> None:
    """In a room and in a private chat, though the server lists it still."""
    await _summary_for_a_step(both)
    assert (await both.address(reply=_reply(RESULT)))["isError"] is False
    assert both.sent() == ["read"], "the server's other tool works as before"
    listed = [tool["name"] for tool in (await both.address(listing=True))["tools"]]
    assert listed == ["read"]
    both.wire.replies.append(_list_or(None))
    assert "summary" not in json.dumps(await both.daimon("find_tools", query="What summary does"))
    both.sent()
    both.wire.replies.clear()
    assert (await both.address("summary", _reply(RESULT)))["isError"]
    assert (await both.connection("summary", _reply(RESULT, connection=True)))["isError"]
    assert both.sent() == []


CLOSED = {
    "no-mention": {"direct_mention_message_id": None, "direct_mention_user_id": None},
    "private-thread": {"public_thread": False},
    "shared-channel": {"shared_channel": True},
    "foreign-sender": {"sender_foreign": True},
    "helper": {"helper_of": uuid4()},
}


@pytest.mark.parametrize("place", CLOSED)
async def test_no_place_opens_on_the_connection_that_the_address_keeps_closed(
    both: Both, place: str
) -> None:
    await both.setup.change_origin(**CLOSED[place])
    old = await both.address(reply=_reply(RESULT))
    assert old["isError"]
    new = await both.connection(reply=_reply(RESULT, connection=True))
    assert new["isError"]
    assert both.sent() == []


async def _north(both: Both, **changes: object) -> None:
    """The one Space, whose members have the server in GENERAL, with `changes`."""
    room = both.setup.room
    north = {"member_roles": [TEAM], "rooms": [GENERAL], "mcp_servers": ["tools"], **changes}
    policy = {**from_yaml_spaces({"north": north}), "internal_role_ids": [TEAM]}
    async with room.sessions.begin() as db:
        await set_access_policy(
            db, tenant_id=room.tenant_id, policy=TenantAccessPolicy.model_validate(policy)
        )
        await put_named_spaces(db, tenant_id=room.tenant_id, rooms={"north": (GENERAL,)})


async def _guests_read(both: Both, *, team_room: bool = True) -> None:
    """A guest of the Space reads its room too, which an admin marked as the team's; without
    the mark the room is contained."""
    room, guests = both.setup.room, "91"
    await _north(both, guest_roles=[guests])
    if team_room:
        await _stored_change(room, team_room_ids=[GENERAL])
    raw = replace(
        room.raw,
        roles={**room.raw.roles, guests: VR},
        members=tuple(
            replace(member, role_ids=(guests,)) if member.id == OTHER else member
            for member in room.raw.members
        ),
    )
    async with room.sessions.begin() as db:
        await _on(db, room.tenant_id, "audience_hold", FeatureTarget("workspace"))
    await room.publish(raw, _ordinary(raw, team_rooms=(GENERAL,) if team_room else ()))
    both.setup.discord.load(raw)


async def _sealed(both: Both) -> None:
    """The session began while only this room's things could be in it."""
    await both.setup.change_mapping(seal_ids=[GENERAL])
    seal = origin_stamp(channel_id=GENERAL, thread_id=THREAD, seal=frozenset({GENERAL}))
    both.setup.effective["metadata"].update(seal)


async def _token(both: Both, db: Any, **what: Any) -> None:
    """The session's credential, made again with `what`."""
    issued = both.setup.issued.credential
    both.token, *_ = await mint_chat_mcp_token(
        db, account_id=issued.account_id, agent_id=issued.agent_id, secret=SECRET.encode(),
        now=datetime.now(UTC), chat_session_id=issued.grant, session_kind=issued.session_kind,
        **what,
    )  # fmt: skip


async def _held(both: Both) -> None:
    """People from outside read along, so the turn's credential is held to its room."""
    async with both.setup.sessions.begin() as db:
        await _token(both, db, hold=TurnHold("discord", GENERAL, False))


async def _declared(both: Both, **changes: object) -> None:
    """The settings of this process say something else, and the row is as it was."""
    (door,) = both.settings.mcp_identity.doors
    both.settings.mcp_identity = McpIdentitySettings.model_validate(
        {
            "servers": [door.model_dump(mode="json") | changes],
            "signing_key": both.settings.mcp_identity.signing_key,
        }
    )
    both.start()


PLACES = {
    "as-it-was": (_north, True, True),
    "guests-read": (_guests_read, True, True),
    "stopped-on-the-space": (lambda both: _north(both, mcp_servers=[]), False, False),
    "in-no-space": (lambda both: _north(both, member_roles=["12"]), False, False),
    "contained": (lambda both: _guests_read(both, team_room=False), False, False),
    "sealed": (_sealed, True, True),
    "held": (_held, False, False),
    "workspace-not-declared": (lambda b: _declared(b, workspaces=["discord:12345"]), False, False),
    "agent-not-declared": (lambda both: _declared(both, agents=["another"]), True, True),
}


@pytest.mark.parametrize(
    ("level", "said"),
    [("full", ""), ("ask", "Call make_change"), ("none", "no access"), (None, "")],
)
async def test_the_address_follows_the_level_of_the_tool(both: Both, level: Any, said: str) -> None:
    """A session from before still has the server attached, with no card for a read."""
    tenant = both.setup.room.tenant_id
    tool = {"tenant_id": tenant, "connection_id": both.id, "name": "read"}
    async with both.setup.sessions.begin() as db:
        if level is None:
            await db.execute(text("update connection_tools set level = null"))
        else:
            await connections.set_level(db, **tool, level=level)
    answer = await both.address(reply=_reply(RESULT))
    assert answer["isError"] is bool(said), answer
    assert said in answer["content"][0]["text"] and both.sent() == ([] if said else ["read"])


@pytest.mark.parametrize(
    ("key", "target"),
    [
        ("connections", FeatureTarget("workspace")),
        ("agent_connections", FeatureTarget("agent", agent_id=AGENT)),
    ],
    ids=["workspace", "agent"],
)
async def test_the_address_is_closed_where_connections_are_off(
    both: Both, key: str, target: FeatureTarget
) -> None:
    """Off is no company data on either way, said in words, and no tool is listed."""
    assert (await both.address(listing=True))["tools"], "on, its tools are listed"
    both.sent()
    async with both.setup.sessions.begin() as db:
        await _on(db, both.setup.room.tenant_id, key, target, value="off")
    assert await both.address(reply=_reply(RESULT)) == {
        "isError": True, "content": [{"type": "text", "text": OFF}],
    }  # fmt: skip
    assert (await both.address(listing=True))["tools"] == []
    assert (await both.connection(reply=_reply(RESULT, connection=True)))["isError"]
    assert both.sent() == []


@pytest.mark.parametrize(("change", "old", "new"), PLACES.values(), ids=PLACES)
async def test_the_space_and_the_room_decide_on_both(
    both: Both, change: Any, old: bool, new: bool
) -> None:
    """Where the connection is closed, neither its name nor a tool's is told."""
    await change(both)
    by_address = await both.address(reply=_reply(RESULT))
    assert (both.sent() == ["read"], not by_address["isError"]) == (old, old), by_address
    by_connection = await both.connection(reply=_reply(RESULT, connection=True))
    assert (both.sent() == ["read"], not by_connection["isError"]) == (new, new), by_connection
    if not new:
        told = json.dumps([by_connection, await both.daimon("find_tools", query="What read does")])
        assert "What read does" not in told
        assert "tools (tools)" not in told


@IN_BOTH
async def test_a_routine_reads_by_connection_as_by_the_address(
    both: Both, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An operator's connection asks nobody first; once an admin makes it ask, a run waits for
    its owner's yes."""
    setup = both.setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    private = setup.issued.credential.session_kind == "private"
    room = None if private else GENERAL
    async with setup.sessions.begin() as db:
        routine = await create_routine(
            db, tenant_id=setup.room.tenant_id, created_by_user_id=ASKER, agent_id=AGENT,
            agent_name="reader", cron_expr="0 9 * * *", timezone_="UTC", trigger_message="Read",
            destination_kind="dm" if private else "channel", destination_id=room, channel_id=room,
        )  # fmt: skip
        run = await new_routine_execution(
            db, tenant_id=routine.tenant_id, routine_id=routine.id, expires_at=_at(90),
            revision=await revision_now(db, routine),
        )  # fmt: skip
        await _token(both, db, routine_execution=(routine.id, run))
    if private:
        await setup.change_origin(
            human_invocation=False, attended=False, parent_channel_id=setup.origin.thread_id,
            platform_channel_id=None, platform_message_id=None,
        )  # fmt: skip
    old = await both.address(reply=_reply(RESULT))
    assert both.sent() == ["read"], old
    assert await both.connection(reply=_reply(RESULT, connection=True)) == old
    assert both.sent() == ["read"]
    await _summary_for_a_step(both)
    assert (await both.address("summary", _reply(RESULT)))["isError"]
    assert (await both.connection("summary", _reply(RESULT, connection=True)))["isError"]
    assert both.sent() == [], "a workflow's contained step has it, and no routine"
    ids = {"tenant_id": routine.tenant_id, "connection_id": both.id}
    async with setup.sessions.begin() as db:
        await connections.set_preapproved(db, **ids, preapproved=False)
    assert (await both.connection(reply=_reply(RESULT, connection=True)))["isError"]
    assert both.sent() == []
    async with setup.sessions.begin() as db:
        await connection_approvals.approve(db, **ids, account_id=setup.origin.account_id)
    assert await both.connection(reply=_reply(RESULT, connection=True)) == old
    assert both.sent() == ["read"]
