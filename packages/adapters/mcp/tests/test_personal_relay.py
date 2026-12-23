"""The signed receiver exchange for a person's reads."""

from __future__ import annotations

import asyncio
import json
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from daimon.adapters.mcp.door_transport import (
    BufferedDoorReply,
    DoorRequest,
    encode_door_body,
)
from daimon.adapters.mcp.personal_decision import PersonalDecision
from daimon.adapters.mcp.personal_relay import exchange_personal, refusal_answer
from daimon.core.config import DoorServer, DoorSettings
from daimon.core.mcp_identity import IdentitySigner, generate_signing_key
from daimon.core.mcp_rpc import INITIALIZE_BODY, PROTOCOL_VERSION
from daimon_door import (
    Document,
    Door,
    MemorySpentIds,
    Person,
    PersonalCaller,
    Placed,
    Read,
    document_text,
)

_TOOLS = DoorSettings(
    personal_claims=True,
    tools=(("summary", "read"), ("hidden", "read"), ("edit", "write")),
)
_CALL = {
    "jsonrpc": "2.0",
    "id": "09",
    "method": "tools/call",
    "params": {"name": "summary", "arguments": {"filter": {"active": True}}},
}
_LIST = {"jsonrpc": "2.0", "id": 9, "method": "tools/list"}
_PING = {"jsonrpc": "2.0", "id": 9, "method": "ping"}
_ACK = {"jsonrpc": "2.0", "method": "notifications/initialized"}
_VISIBLE = {"name": "summary", "inputSchema": {"type": "object"}}
_CATALOGUE = {
    "tools": [
        {"name": "edit", "inputSchema": {}},
        {"name": "hidden", "inputSchema": {}},
        _VISIBLE | {"_meta": {"private": True}},
    ]
}
_CONTENT = [{"type": "text", "text": "28"}]
_RESULT = {"content": _CONTENT, "_meta": {"daimon/withheld": True}, "debug": "private"}


def _wire(workspace="123"):
    server = DoorServer(
        name="records",
        issuer="example",
        audience="records",
        url="https://records.example/mcp",
        workspaces=frozenset({f"discord:{workspace}"}),
        agents=("example-agent",),
        channel_scoped=False,
        door=_TOOLS,
    )
    key = generate_signing_key()
    signer = IdentitySigner(key, door_names=frozenset({"records"}), doors=(server,))
    receiver = Door(
        "records",
        [key.public_key()],
        issuer="example",
        workspace=f"discord:{workspace}",
        spent=MemorySpentIds(),
        tools=_TOOLS.tools,
    )
    return SimpleNamespace(server=server, signer=signer, receiver=receiver, posts=[])


def _decision(wire, admitted, *, account="00000000-0000-4000-8000-000000000001"):
    document = None
    if admitted.body["method"] == "tools/call":
        document = Document(
            "records",
            PersonalCaller(Person(account)),
            Read(),
            Placed("private", None, None, 7, private_coverage="checked"),
        )
    deadline = asyncio.get_running_loop().time() + 10
    # The exchange never reads the binding or the scope.
    return PersonalDecision(
        binding=cast(Any, None),
        protocol=admitted.protocol,
        body=encode_door_body(admitted.body),
        server=wire.server,
        scope=cast(Any, None),
        reads=("summary",),
        audience=None if document is None else document_text(document),
        credential_deadline=deadline,
        deadline=deadline,
    )


def _response(request_id, result):
    return httpx.Response(
        200,
        json={"jsonrpc": "2.0", "id": request_id, "result": result},
        headers={"x-private": "receiver"},
    )


async def _verify(wire, post):
    wire.posts.append(post)
    assert (post.method, str(post.url)) == ("POST", wire.server.url)
    assert "x-private" not in post.headers
    body = json.loads(post.content)
    identity = await wire.receiver.token(post.headers["authorization"], body["method"])
    if body["method"] == "tools/call":
        return wire.receiver.call(identity, body["params"])
    assert identity.document_sha is None
    assert "_meta" not in body.get("params", {})
    return body


def _unexpected(post):
    pytest.fail(f"unexpected receiver request to {post.url}")


async def _send(wire, body=_CALL, receive=_unexpected, **changes):
    decision = replace(_decision(wire, DoorRequest(deepcopy(body), PROTOCOL_VERSION)), **changes)
    return await exchange_personal(
        decision, signer=wire.signer, transport=httpx.MockTransport(receive)
    )


async def test_a_read_is_signed_and_answers_without_private_fields():
    wire = _wire()

    async def receive(post):
        call = await _verify(wire, post)
        assert (call.tool, call.arguments) == ("summary", _CALL["params"]["arguments"])
        assert call.document.place.kind == "private"
        return _response("09", _RESULT)

    reply = await _send(wire, receive=receive)
    assert reply == BufferedDoorReply(
        200, {"jsonrpc": "2.0", "id": "09", "result": {"content": _CONTENT}}
    )


@pytest.mark.parametrize("body", [INITIALIZE_BODY, _ACK, _PING, _LIST])
async def test_shared_discovery_exchange(body):
    wire = _wire()
    decision = _decision(wire, DoorRequest(deepcopy(body), PROTOCOL_VERSION))
    initialization = {
        "protocolVersion": PROTOCOL_VERSION,
        "capabilities": {"tools": {}, "resources": {}},
        "serverInfo": {"name": "records", "version": "1"},
    }

    async def receive(post):
        assert await _verify(wire, post) == body
        if body == _ACK:
            return httpx.Response(204)
        result = initialization if body == INITIALIZE_BODY else _CATALOGUE
        return _response(body["id"], result)

    reply = await exchange_personal(
        decision, signer=wire.signer, transport=httpx.MockTransport(receive)
    )
    assert len(wire.posts) == 1
    if body == _ACK:
        assert reply == BufferedDoorReply(204)
        return
    if body == INITIALIZE_BODY:
        expected = initialization | {"capabilities": {"tools": {}}}
    elif body == _LIST:
        expected = {"tools": [_VISIBLE]}
    else:
        expected = {}
    assert reply == BufferedDoorReply(200, {"jsonrpc": "2.0", "id": body["id"], "result": expected})
    assert reply.catalogue is None


@pytest.mark.parametrize("fault", ["id", "lost"])
async def test_a_bad_reply_is_sent_once_and_gives_no_answer(fault):
    wire = _wire()

    async def receive(post):
        await _verify(wire, post)
        if fault == "lost":
            raise httpx.ReadTimeout("private receiver failure", request=post)
        return _response(9, _RESULT)

    assert await _send(wire, receive=receive) == BufferedDoorReply(502)
    assert len(wire.posts) == 1


@pytest.mark.parametrize(
    ("reason", "status", "message"),
    [
        ("invalid", 401, "Sign in to Daimon again."),
        ("membership", 403, "You don’t have access to company data in this server."),
        ("connection", 403, "This company-data connection isn’t available to you."),
        ("spaces_off", 403, "Company-data search isn’t enabled in this server."),
        ("unavailable", 503, "Daimon can’t check your access right now. Try again later."),
    ],
)
def test_each_refusal_has_plain_words(reason, status, message):
    assert refusal_answer(reason) == (status, message)


async def test_expired_decision_cannot_sign():
    assert await _send(_wire(), deadline=0.0) == BufferedDoorReply(503)


async def test_exchange_refuses_a_read_the_decision_does_not_hold():
    wire = _wire()
    body = _CALL | {"params": {"name": "hidden", "arguments": {}}}
    decision = _decision(wire, DoorRequest(body, PROTOCOL_VERSION))
    assert "summary" in decision.reads and "hidden" not in decision.reads

    reply = await exchange_personal(
        decision, signer=wire.signer, transport=httpx.MockTransport(_unexpected)
    )
    assert reply == BufferedDoorReply(403)
