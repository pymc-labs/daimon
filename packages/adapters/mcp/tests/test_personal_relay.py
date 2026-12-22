"""Personal HTTP entrances and their shared signed receiver exchange."""

from __future__ import annotations

import asyncio
import importlib
import importlib.util
import json
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from daimon.adapters.mcp.door_transport import (
    BufferedDoorReply,
    DoorRequest,
    encode_door_body,
)
from daimon.adapters.mcp.hub.personal import PersonalLogin
from daimon.adapters.mcp.personal_access import personal_tool_refusal
from daimon.adapters.mcp.personal_decision import PersonalDecision, PersonalRefused
from daimon.core.config import DoorServer, DoorSettings
from daimon.core.mcp_identity import IdentitySigner, generate_signing_key
from daimon.core.mcp_rpc import INITIALIZE_BODY, PROTOCOL_VERSION
from daimon.core.stores.mcp_tokens import revoke_mcp_token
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
from starlette.responses import Response
from structlog.testing import capture_logs

from .hub import test_personal_oauth as oauth
from .hub.test_personal import D19, D20
from .hub.test_personal_oauth import oauth_storage as oauth_storage
from .hub.test_personal_oauth import personal_app as personal_app
from .hub.test_personal_oauth import platform_http as platform_http
from .test_personal_auth import _confirm, _issued
from .test_personal_auth import keys as keys
from .test_personal_protocol import _request

_MODULE = "daimon.adapters.mcp.personal_relay"
_PATH = "/personal/discord/mcp-identity/123/records"
_HUB_PATH = "/discord/mcp-identity/19/records"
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
_AUTH = (b"authorization", b"Bearer example")


def _api():
    assert importlib.util.find_spec(_MODULE) is not None, "missing personal relay"
    return importlib.import_module(_MODULE)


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


def _handler(wire, decide, receive=_unexpected, *, path=_PATH):
    return _api().build_personal_handler(
        path=path,
        decide=decide,
        server=wire.server.name,
        signer=wire.signer,
        transport=httpx.MockTransport(receive),
    )


async def _post(handler, body, *, path=_PATH, headers=(_AUTH,), raw_path=None):
    data = body if isinstance(body, bytes) else json.dumps(body).encode()
    request, _ = _request(
        (data,),
        path=path,
        raw_path=path.encode() if raw_path is None else raw_path,
        headers=headers,
    )
    return await handler(request)


@pytest.mark.parametrize("failure", [False, True])
async def test_key_revocation_applies_on_the_next_request(keys, failure):
    wire = _wire()
    token, facts = await _issued(keys, "dedicated")
    events = []

    async def decide(*, token, admitted):
        events.append("decide")
        inspected = await keys.inspect(token)
        if isinstance(inspected, str):
            raise PersonalRefused(inspected)
        assert inspected == facts
        deadline = await _confirm(keys, token, inspected)
        assert isinstance(deadline, float)
        decision = _decision(wire, admitted, account=str(keys.owner.account_id))
        decision = replace(decision, deadline=deadline)
        admitted.body["params"]["arguments"]["filter"]["active"] = False
        return decision

    async def receive(post):
        events.append("post")
        assert post.headers["mcp-protocol-version"] == "2025-11-25"
        assert token not in post.headers["authorization"]
        call = await _verify(wire, post)
        assert call.tool == "summary"
        assert call.arguments == _CALL["params"]["arguments"]
        assert call.document.caller == PersonalCaller(Person(str(keys.owner.account_id)))
        assert call.document.place.kind == "private"
        jti = facts.jti
        async with keys.sessions.begin() as writer:
            revoked = await revoke_mcp_token(writer, jti=jti, now=datetime.now(UTC))
            assert revoked is not None
        if failure:
            raise httpx.ReadTimeout("private receiver failure", request=post)
        return _response("09", _RESULT)

    handler = _handler(wire, decide, receive)
    headers = (
        (b"authorization", f"bEaReR {token}".encode()),
        (b"mcp-protocol-version", b"2025-11-25"),
        (b"x-private", b"client"),
    )
    first = await _post(handler, _CALL, headers=headers)
    assert events == ["decide", "post"]
    assert len(wire.posts) == 1
    assert "x-private" not in first.headers
    if failure:
        assert (first.status_code, first.body) == (502, b"")
    else:
        assert first.status_code == 200
        assert json.loads(first.body) == {
            "jsonrpc": "2.0",
            "id": "09",
            "result": {"content": _CONTENT},
        }

    second = await _post(handler, _CALL, headers=headers)
    assert second.status_code == 401
    assert events == ["decide", "post", "decide"]
    assert len(wire.posts) == 1


async def test_hub_uses_the_bound_resource_and_preserves_its_challenge(personal_app):
    build, _, _ = personal_app
    app, providers, _, resources = build()
    async with oauth.browser(app) as client:
        client_id = await oauth.register(client, "discord")
        good = await oauth.login(client, "discord", client_id, D19)
        other = await oauth.login(client, "discord", client_id, D20)

    wire = _wire("19")
    provider = providers["discord"]
    resource = resources[D19]
    attempts = []

    async def decide(*, token, admitted):
        attempts.append(token)
        login = await provider.authenticate(resource, token)
        if isinstance(login, Response):
            raise PersonalRefused("hub", login)
        assert isinstance(login, PersonalLogin)
        assert provider.access_expiry(resource, token) is not None
        return _decision(wire, admitted)

    async def receive(post):
        assert await _verify(wire, post) == _LIST
        return _response(9, _CATALOGUE)

    handler = _handler(wire, decide, receive, path=_HUB_PATH)
    access = good["access_token"]
    wrong = other["access_token"]
    response = await _post(
        handler,
        _LIST,
        path=_HUB_PATH,
        headers=((b"authorization", f"Bearer {access}".encode()),),
    )
    assert response.status_code == 200
    assert json.loads(response.body)["result"] == {"tools": [_VISIBLE]}
    assert attempts == [access]

    for headers in (
        (),
        ((b"authorization", b"Basic ignored"),),
        ((b"authorization", f"Bearer {wrong}".encode()),),
    ):
        rejected = await _post(handler, _LIST, path=_HUB_PATH, headers=headers)
        assert rejected.status_code == 401
        assert rejected.headers["www-authenticate"] == provider.challenge(resource)
        assert rejected.body == b"Sign in to Daimon again, or reconnect with your personal key."
    assert attempts == [access, "", "", wrong]
    assert len(wire.posts) == 1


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

    reply = await _api().exchange_personal(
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


@pytest.mark.parametrize("fault", ["id", "tool"])
async def test_bad_reply_never_reenters_admission(fault):
    wire = _wire()
    decisions = []

    async def decide(*, token, admitted):
        decisions.append(token)
        return _decision(wire, admitted)

    async def receive(post):
        await _verify(wire, post)
        if fault == "id":
            return _response(9, _RESULT)
        return _response("09", _RESULT | {"isError": True})

    handler = _handler(wire, decide, receive)
    response = await _post(handler, _CALL)
    assert (response.status_code, response.body) == (502, b"")
    assert decisions == ["example"]
    assert len(wire.posts) == 1


async def test_parser_refuses_before_decision():
    async def decide(*, token, admitted):
        pytest.fail("invalid request reached the decision")

    response = await _post(_handler(_wire(), decide), _PING, headers=(_AUTH, _AUTH))
    assert (response.status_code, response.body) == (401, b"")


@pytest.mark.parametrize(
    ("reason", "status", "message"),
    [
        (
            "link",
            403,
            "Daimon can’t match this key to your workspace account. "
            "Sign in with your workspace account.",
        ),
        ("membership", 403, "You don’t have access to company data in this workspace."),
        ("missing_tenant", 403, "You don’t have access to company data in this workspace."),
        ("suspended", 403, "This account is suspended."),
        ("connection", 403, "This company-data connection isn’t available to you."),
        ("spaces_off", 403, "Company-data search isn’t enabled in this workspace."),
        ("unavailable", 503, "Daimon can’t check your access right now. Try again later."),
        ("setup", 503, "The company-data connection isn’t ready. Try again later."),
    ],
)
async def test_admission_refusal_keeps_the_request_id(reason, status, message):
    async def decide(*, token, admitted):
        raise PersonalRefused(reason)

    response = await _post(_handler(_wire(), decide), _CALL)
    assert response.status_code == status
    assert json.loads(response.body) == {
        "jsonrpc": "2.0",
        "id": "09",
        "error": {"code": -32000, "message": message},
    }


@pytest.mark.parametrize("reason", ["invalid", "coding"])
async def test_unusable_key_gets_the_sign_in_text(reason):
    async def decide(*, token, admitted):
        raise PersonalRefused(reason)

    response = await _post(_handler(_wire(), decide), _CALL)
    assert response.status_code == 401
    assert response.body == b"Sign in to Daimon again, or reconnect with your personal key."


async def test_notification_refusal_has_no_invented_id():
    async def decide(*, token, admitted):
        raise PersonalRefused("membership")

    response = await _post(_handler(_wire(), decide), _ACK)
    assert (response.status_code, response.body) == (403, b"")


async def test_write_refusal_preserves_the_existing_envelope():
    refusal = personal_tool_refusal(
        "09",
        _TOOLS,
        "edit",
        denied=frozenset(),
        asks=frozenset(),
        operator_writes=frozenset(),
    )

    async def decide(*, token, admitted):
        assert admitted.body["params"]["name"] == "edit"
        raise PersonalRefused("tool", refusal)

    body = _CALL | {"params": {"name": "edit", "arguments": {}}}
    response = await _post(_handler(_wire(), decide), body)
    assert response.status_code == 200
    assert json.loads(response.body) == refusal
    assert refusal["error"]["data"]["code"] == "change_needs_chat"


async def test_expired_decision_cannot_sign():
    wire = _wire()

    async def decide(*, token, admitted):
        return replace(_decision(wire, admitted), deadline=0.0)

    response = await _post(_handler(wire, decide), _CALL)
    assert (response.status_code, response.body) == (503, b"")


async def test_exchange_refuses_a_read_the_decision_does_not_hold():
    wire = _wire()
    body = _CALL | {"params": {"name": "hidden", "arguments": {}}}
    decision = _decision(wire, DoorRequest(body, PROTOCOL_VERSION))
    assert "summary" in decision.reads and "hidden" not in decision.reads

    reply = await _api().exchange_personal(
        decision, signer=wire.signer, transport=httpx.MockTransport(_unexpected)
    )
    assert reply == BufferedDoorReply(403)


@pytest.mark.parametrize(
    ("outcome", "status", "reason"),
    [("parser", 401, "request"), ("admission", 403, "membership"), ("exchange", 502, "exchange")],
)
async def test_refusal_is_logged_without_private_values(outcome, status, reason):
    wire = _wire()
    person = "00000000-0000-4000-8000-000000000001"

    async def decide(*, token, admitted):
        if outcome == "admission":
            raise PersonalRefused("membership")
        return _decision(wire, admitted, account=person)

    async def receive(post):
        await _verify(wire, post)
        raise httpx.ReadTimeout("private receiver failure", request=post)

    headers = (_AUTH, _AUTH) if outcome == "parser" else (_AUTH,)
    with capture_logs() as logs:
        response = await _post(_handler(wire, decide, receive), _CALL, headers=headers)
    assert response.status_code == status
    assert [entry for entry in logs if entry["event"] == "personal.relay_refused"] == [
        {
            "event": "personal.relay_refused",
            "log_level": "info",
            "status": status,
            "reason": reason,
            "server": "records",
        }
    ]
    written = repr(logs)
    for private in ("Bearer", "example-agent", person, "active", "private receiver failure"):
        assert private not in written
    assert "'example'" not in written
