"""One signed request and one buffered response through a mounted receiver."""

import asyncio
import base64
import hashlib
import json
import sys
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime

import httpx
import jwt
import pytest
from daimon.adapters.mcp import door_transport
from daimon.adapters.mcp.door_transport import (
    BufferedDoorReply,
    DoorRequest,
    buffer_door_reply,
    canonical_post,
    edit_outcome,
    parse_door_body,
    public_door_answer,
)
from daimon.core.config import DoorServer
from daimon.core.mcp_identity import IdentitySigner, ReservedAudience, generate_signing_key
from daimon.core.mcp_rpc import MAX_RESPONSE_BYTES
from daimon_door import (
    Document,
    Door,
    GateOff,
    History,
    LiveCaller,
    MemorySpentIds,
    OwnerRead,
    Person,
    Placed,
    Read,
    Refused,
    Space,
    UnattendedCaller,
    key_id,
)
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Mount, Route
from structlog.testing import capture_logs

NOW = datetime(2026, 12, 18, 12, tzinfo=UTC)
REGISTRATION = DoorServer.model_validate(
    {
        "name": "records",
        "url": "https://records.example/mcp",
        "issuer": "daimon",
        "audience": "records",
        "workspaces": ["discord:19"],
        "agents": ["example"],
        "door": {"tools": [["summary", "read"], ["rewrite", "write"]]},
    }
)
PATH = "/personal/records"
CALL = b'{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"summary","arguments":{"count":7}}}'
LIST = b'{"jsonrpc":"2.0","id":9,"method":"tools/list"}'
INIT_PARAMS = {
    "protocolVersion": "2025-11-25",
    "capabilities": {},
    "clientInfo": {"name": "editor", "version": "1"},
}
INIT = {"jsonrpc": "2.0", "id": 9, "method": "initialize", "params": INIT_PARAMS}
RESULT = b'{"jsonrpc":"2.0","id":9,"result":{"content":[{"type":"text","text":"28"}]}}'
PRIVATE_RESULT = (
    b'{"jsonrpc":"2.0","id":9,"result":{"content":[{"type":"text","text":"28","_meta":{"private":true}}],'
    b'"structuredContent":{"count":28},"isError":false,'
    b'"_meta":{"daimon/withheld":true,"daimon/link":"private","example/extra":7},"debug":"private"}}'
)
PRIVATE_ERROR = (
    b'{"jsonrpc":"2.0","id":9,"error":{"code":-32000,"message":"read failed",'
    b'"data":{"detail":"private"},"_meta":{"private":true}}}'
)
ERROR = b'{"jsonrpc":"2.0","id":9,"error":{"code":-32000,"message":"read failed"}}'
SSE = "text/event-stream"
JSON = "application/json"

DOCUMENT = Document(
    "records",
    LiveCaller(Person("360fdee0-9f31-4db4-bacc-4e2466ba728d")),
    Read(),
    Placed(
        "space",
        "21",
        "22",
        17,
        (Space("records", "member"),),
        History(("discord:19:21",)),
        all_readers_internal=True,
    ),
)
AUDIENCE = (
    '{"caller":{"kind":"live","person":{"account":"360fdee0-9f31-4db4-bacc-4e2466ba728d",'
    '"email":null,"email_how":null,"github_id":null}},"operation":{"kind":"read"},'
    '"place":{"all_readers_internal":true,"history":{"closed_threads":[],"open_threads":[],'
    '"rooms":["discord:19:21"],"unlisted_threads":"closed"},"kind":"space","outcome":"placed",'
    '"own":null,"policy_rev":17,"private_coverage":null,"reader_emails":null,"room":"21",'
    '"spaces":[{"name":"records","settings":{},"standing":"member"}],"thread":"22"},'
    '"server":"records","v":2}'
)


def _sha256(text: str) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(text.encode()).digest()).decode().rstrip("=")


def _test_signer():
    return IdentitySigner(
        generate_signing_key(), door_names=frozenset({"records"}), doors=(REGISTRATION,)
    )


@asynccontextmanager
async def _mounted_sender(
    wire: httpx.AsyncBaseTransport,
    *,
    signer: IdentitySigner | None = None,
    document: Document | None = DOCUMENT,
    workspace: str = "discord:19",
    prefix: str = "",
    receives: list[dict] | None = None,
    missing_raw_path: bool = False,
):
    signer = signer or _test_signer()
    buffered = []

    async def receive(request: Request) -> Response:
        admitted = (
            await parse_door_body(request)
            if canonical_post(request, PATH)
            else BufferedDoorReply(503)
        )
        if isinstance(admitted, BufferedDoorReply):
            buffered.append(admitted)
            return Response(status_code=admitted.status)
        original = deepcopy(admitted)
        reply = await buffer_door_reply(
            admitted, REGISTRATION, signer, workspace, NOW, document, transport=wire
        )
        buffered.append(reply)
        assert admitted == original
        if reply.status not in (200, 202, 204):
            return Response(status_code=reply.status)
        private = deepcopy(reply.answer)
        try:
            answer = public_door_answer(admitted, reply)
        except ValueError as error:
            assert str(error) == "invalid receiver response"
            return Response(status_code=502)
        finally:
            assert reply.answer == private
        if answer is None:
            return Response(status_code=reply.status)
        return JSONResponse(answer, status_code=reply.status)

    inner = Starlette(routes=[Route("/personal/{name:path}", receive, methods=["GET", "POST"])])
    mounted = Starlette(routes=[Mount(prefix, app=inner)]) if prefix else inner

    async def app(scope, receive, send):
        if missing_raw_path:
            scope = {key: value for key, value in scope.items() if key != "raw_path"}

        async def counted_receive():
            message = await receive()
            if receives is not None:
                receives.append(message)
            return message

        await mounted(scope, counted_receive, send)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://internal.example"
    ) as client:
        yield client, buffered


@pytest.mark.parametrize(
    ("body", "media", "status", "expected"),
    [
        (RESULT, JSON, 200, {"result": {"content": [{"type": "text", "text": "28"}]}}),
        (
            b'{"jsonrpc":"2.0","id":9,"result":{"content":[]}}',
            JSON,
            200,
            {"result": {"content": []}},
        ),
        (
            PRIVATE_RESULT,
            JSON,
            200,
            {
                "result": {
                    "content": [{"type": "text", "text": "28"}],
                    "structuredContent": {"count": 28},
                    "isError": False,
                }
            },
        ),
        (PRIVATE_ERROR, JSON, 200, {"error": {"code": -32000, "message": "read failed"}}),
        (
            b"data: " + PRIVATE_ERROR + b"\n\n",
            SSE,
            200,
            {"error": {"code": -32000, "message": "read failed"}},
        ),
        (b'{"jsonrpc":"2.0","id":9,"result":{"debug":"private"}}', JSON, 502, None),
        (b'{"jsonrpc":"2.0","id":9,"result":{"content":[]},"extra":null}', JSON, 502, None),
        (ERROR, JSON, 200, {"error": {"code": -32000, "message": "read failed"}}),
        (
            b":comment\r\n\r\ndata: " + RESULT + b"\r\n\r\n",
            SSE,
            200,
            {"result": {"content": [{"type": "text", "text": "28"}]}},
        ),
        (
            b'data: {"jsonrpc":"2.0",\ndata: "id":9,"result":{"content":[{"type":"text","text":"28"}]}}\n\n',
            SSE,
            200,
            {"result": {"content": [{"type": "text", "text": "28"}]}},
        ),
        (b"data: " + RESULT, SSE, 502, None),
        (b"data: " + RESULT + b"\n\ndata: " + ERROR + b"\n", SSE, 502, None),
        (b"data: " + RESULT + b"\n\ndata: " + ERROR + b"\n\n", SSE, 502, None),
        (b'{"jsonrpc":"2.0","id":9,"result":{},"error":null}', JSON, 502, None),
        (b'{"jsonrpc":"2.0","id":9,"result":null}', JSON, 502, None),
        (b'{"jsonrpc":"2.0","id":9,"error":{"code":true,"message":1}}', JSON, 502, None),
        (b'{"jsonrpc":"2.0","id":9,"result":{},"result":{}}', JSON, 502, None),
        (b'{"jsonrpc":"2.0","id":"9","result":{}}', JSON, 502, None),
        (b'{"jsonrpc":"2.0","id":8,"result":{}}', JSON, 502, None),
        (RESULT, "text/plain", 502, None),
        (b" " * (MAX_RESPONSE_BYTES + 1), JSON, 502, None),
    ],
    ids=[
        "result",
        "empty-content",
        "public-result",
        "public-error",
        "public-error-event",
        "missing-content",
        "extra-envelope-member",
        "error",
        "crlf-event",
        "multiline-event",
        "unfinished-event",
        "unfinished-second-event",
        "second-event",
        "result-and-error",
        "null-result",
        "invalid-error",
        "duplicate-result",
        "wrong-id-type",
        "wrong-id",
        "wrong-media-type",
        "response-too-large",
    ],
)
async def test_only_one_complete_matching_response_is_buffered(body, media, status, expected):
    attempts = []

    def respond(request: httpx.Request) -> httpx.Response:
        attempts.append(request)
        assert (request.method, str(request.url)) == ("POST", "https://records.example/mcp")
        return httpx.Response(200, content=body, headers={"content-type": media})

    async with _mounted_sender(httpx.MockTransport(respond)) as (client, buffered):
        response = await client.post(PATH, content=CALL)
    assert len(attempts) == 1
    assert response.status_code == status
    if expected is None:
        assert response.content == b""
    else:
        assert response.json() == {"jsonrpc": "2.0", "id": 9, **expected}
        assert buffered[0].audience == AUDIENCE
        assert AUDIENCE not in repr(buffered[0])
        if media == JSON:
            assert buffered[0].answer == json.loads(body)


@pytest.mark.parametrize(
    ("method", "path", "body", "status"),
    [
        ("POST", PATH + "/", CALL, 503),
        ("POST", PATH + "?trace=1", CALL, 503),
        ("POST", "/personal/%72ecords", CALL, 503),
        ("POST", "/personal/other", CALL, 503),
        ("GET", PATH, CALL, 503),
        ("POST", PATH, b"\xff", 400),
        ("POST", PATH, b'{"jsonrpc":"2.0","method":"ping"}', 400),
        ("POST", PATH, b'{"jsonrpc":"2.0","id":null,"method":"ping"}', 400),
        ("POST", PATH, b'{"jsonrpc":"2.0","id":9,"method":"notifications/initialized"}', 400),
        ("POST", PATH, b'[{"jsonrpc":"2.0","id":9,"method":"ping"}]', 400),
        ("POST", PATH, b'{"jsonrpc":"2.0","id":9,"id":10,"method":"ping"}', 400),
        ("POST", PATH, b'{"jsonrpc":"2.0","id":true,"method":"ping"}', 400),
        ("POST", PATH, b'{"jsonrpc":"2.0","id":9,"method":"alien"}', 400),
        (
            "POST",
            PATH,
            b'{"jsonrpc":"2.0","id":9,"method":"tools/list","params":{"cursor":"more"}}',
            400,
        ),
        ("POST", PATH, CALL.replace(b'"count":7', b'"count":1e400'), 400),
        ("POST", PATH, CALL.replace(b'"count":7', b'"count":7,"count":8'), 400),
        ("POST", PATH, CALL.replace(b'"arguments":{"count":7}', b'"arguments":[]'), 400),
        ("POST", PATH, CALL.replace(b'"arguments":{"count":7}', b'"extra":{}'), 400),
        ("POST", PATH, CALL.replace(b'"summary"', b'"rewrite"'), 403),
        ("POST", PATH, CALL.replace(b'"summary"', b'"undeclared"'), 403),
        ("POST", PATH, b" " * (MAX_RESPONSE_BYTES + 1), 413),
        ("POST", PATH, CALL + b" " * (MAX_RESPONSE_BYTES - len(CALL) + 1), 413),
        (
            "POST",
            PATH,
            CALL.replace(
                b'{"count":7}',
                b'{"count":7,"pad":"' + b"x" * (MAX_RESPONSE_BYTES - len(CALL) - 25) + b'"}',
            ),
            413,
        ),
    ],
    ids=[
        "trailing-slash",
        "query",
        "encoded-alias",
        "wrong-name",
        "get",
        "invalid-utf8",
        "missing-id",
        "null-id",
        "notification-with-id",
        "batch",
        "duplicate-id",
        "boolean-id",
        "unknown-method",
        "cursor",
        "nonfinite-number",
        "duplicate-argument",
        "array-arguments",
        "extra-call-parameter",
        "declared-write",
        "undeclared-tool",
        "body-too-large",
        "padded-body-too-large",
        "signed-body-too-large",
    ],
)
async def test_unacceptable_requests_never_reach_the_receiver(
    method, path, body, status, monkeypatch
):
    signatures = []
    signer = _test_signer()
    actual_sign = signer.door_token

    def sign(*args):
        signatures.append(True)
        return actual_sign(*args)

    monkeypatch.setattr(signer, "door_token", sign)
    receives = []
    async with _mounted_sender(
        httpx.MockTransport(lambda _: pytest.fail("the receiver was contacted")),
        receives=receives,
        signer=signer,
    ) as (client, buffered):
        with capture_logs() as logs:
            response = await client.request(method, path, content=body)
    assert (response.status_code, response.content) == (status, b"")
    assert buffered[0].status == status
    signed_oversize = status == 413 and len(body) <= MAX_RESPONSE_BYTES
    assert len(signatures) == int(signed_oversize)
    assert not logs
    if status == 503 or len(body) > MAX_RESPONSE_BYTES:
        assert receives == []


async def test_missing_raw_path_is_refused_before_receiving(monkeypatch):
    signer = _test_signer()
    monkeypatch.setattr(signer, "door_token", lambda *_: pytest.fail("signed"))
    receives = []
    async with _mounted_sender(
        httpx.MockTransport(lambda _: pytest.fail("sent")),
        receives=receives,
        missing_raw_path=True,
        signer=signer,
    ) as (client, _):
        response = await client.post(PATH, content=CALL)
    assert (response.status_code, response.content, receives) == (503, b"", [])


async def test_streamed_size_is_capped_without_declared_length(monkeypatch):
    signer = _test_signer()
    monkeypatch.setattr(signer, "door_token", lambda *_: pytest.fail("signed"))
    receives = []

    async def chunks():
        yield CALL + b" " * (1_048_576 - len(CALL))
        yield b" "

    async with _mounted_sender(
        httpx.MockTransport(lambda _: pytest.fail("sent")), receives=receives, signer=signer
    ) as (client, _):
        response = await client.post(PATH, content=chunks())
    assert (response.status_code, response.content) == (413, b"")
    assert [len(message["body"]) for message in receives] == [1_048_576, 1]


@pytest.mark.parametrize(
    ("arguments", "expected"),
    [
        (b"", {}),
        (b',"arguments":null', {}),
        (
            b',"arguments":{"nested":[{"count":7,"_meta":{"x":1}}]}',
            {"nested": [{"count": 7, "_meta": {"x": 1}}]},
        ),
    ],
    ids=["omitted", "null", "nested"],
)
async def test_chunked_request_keeps_admitted_arguments(arguments, expected):
    async def chunks():
        yield b'{"jsonrpc":"2.0","id":"9","method":"tools/call",'
        yield b'"params":{"name":"summary"' + arguments + b"}}"

    def respond(request):
        assert json.loads(request.content)["params"] == {
            "name": "summary",
            "arguments": expected,
            "_meta": {"daimon/audience": AUDIENCE},
        }
        return httpx.Response(
            200, content=RESULT.replace(b'"id":9', b'"id":"9"'), headers={"content-type": JSON}
        )

    receives = []
    async with _mounted_sender(httpx.MockTransport(respond), receives=receives) as (client, _):
        response = await client.post(PATH, content=chunks())
    assert (response.status_code, response.content) == (200, RESULT.replace(b'"id":9', b'"id":"9"'))
    assert len(receives) == 3  # Two payload chunks and ASGI's end-of-body message.


@pytest.mark.parametrize(
    ("body", "document", "status"),
    [(CALL, None, 403), (LIST, DOCUMENT, 400)],
    ids=["call-without-document", "list-with-document"],
)
async def test_receiver_transport_requires_a_document_exactly_for_tool_calls(
    body: bytes, document: Document | None, status: int
) -> None:
    async with _mounted_sender(
        httpx.MockTransport(lambda _: pytest.fail("the receiver was contacted")),
        document=document,
    ) as (client, _):
        response = await client.post(PATH, content=body)
    assert (response.status_code, response.content) == (status, b"")


@pytest.mark.parametrize(
    ("tool", "write", "signed", "email_how", "by", "status"),
    [
        ("google_mail_draft", True, None, "imported", "rule", 403),
        ("google_mail_draft", False, None, "imported", "rule", 403),
        ("rewrite", True, "{}", "imported", "rule", 403),
        ("google_mail_draft", True, '{"subject":"changed"}', "imported", "rule", 503),
        ("google_mail_draft", True, "{}", None, "rule", 503),
        ("google_mail_draft", True, "{}", "imported", "operator", 403),
    ],
)
async def test_receiver_transport_refuses_unauthorized_writes(
    tool, write, signed, email_how, by, status
):
    server = REGISTRATION.model_copy(
        update={
            "door": REGISTRATION.door.model_copy(
                update={"tools": (*REGISTRATION.door.tools, ("google_mail_draft", "write"))}
            )
        }
    )
    signer = IdentitySigner(
        generate_signing_key(), door_names=frozenset({server.name}), doors=(server,)
    )
    document = replace(
        DOCUMENT,
        place=Placed(
            "private",
            None,
            None,
            17,
            (Space("records", "member"),),
            History(()),
            private_coverage=None if write else "checked",
        ),
        caller=LiveCaller(
            Person(
                "360fdee0-9f31-4db4-bacc-4e2466ba728d",
                "reader@example.test" if email_how else None,
                email_how,
            )
        ),
        operation=GateOff(by, _sha256(f"records\n{tool}\n{{}}")) if write else Read(),
    )
    body = json.loads(CALL)
    body["params"]["name"] = tool
    reply = await buffer_door_reply(
        DoorRequest(body, "2025-06-18"),
        server,
        signer,
        "discord:19",
        NOW,
        document,
        transport=httpx.MockTransport(lambda _: pytest.fail("the receiver was contacted")),
        signed_arguments=signed,
    )
    assert reply == BufferedDoorReply(status)


_RUN = replace(DOCUMENT, caller=UnattendedCaller("run", None))


@pytest.mark.parametrize(
    ("tool", "document", "signed", "status"),
    [
        pytest.param("rewrite", _RUN, "{}", 200, id="live run"),
        pytest.param("rewrite", _RUN, '{"title":"changed"}', 503, id="other arguments"),
        pytest.param("rewrite", _RUN, None, 403, id="arguments not checked"),
        pytest.param("pay", _RUN, "{}", 503, id="needs a person"),
        pytest.param(
            "rewrite",
            replace(_RUN, caller=UnattendedCaller("routine", None)),
            "{}",
            503,
            id="routine",
        ),
    ],
)
async def test_an_unasked_write_is_signed_only_for_a_live_run(tool, document, signed, status):
    door = REGISTRATION.door.model_copy(
        update={"tools": (*REGISTRATION.door.tools, ("pay", "needs_a_person"))}
    )
    server = REGISTRATION.model_copy(update={"door": door})
    signer = IdentitySigner(
        generate_signing_key(), door_names=frozenset({server.name}), doors=(server,)
    )
    sent = []

    def answer(request):
        sent.append(request)
        return httpx.Response(200, content=RESULT, headers={"content-type": "application/json"})

    body = json.loads(CALL)
    body["params"] = {"name": tool, "arguments": {}}
    reply = await buffer_door_reply(
        DoorRequest(body, "2025-06-18"),
        server,
        signer,
        "discord:19",
        NOW,
        replace(document, operation=GateOff("routine", _sha256(f"records\n{tool}\n{{}}"))),
        transport=httpx.MockTransport(answer),
        signed_arguments=signed,
    )
    assert reply.status == status, "only a live run's own write in a room is signed"
    assert len(sent) == (status == 200), "an unsigned write is never sent"


@pytest.mark.parametrize(
    "document",
    [
        replace(DOCUMENT, operation=GateOff("rule", _sha256("rewrite"))),
        replace(DOCUMENT, server="other"),
    ],
    ids=["non-read-operation", "different-server"],
)
def test_receiver_signer_requires_a_read_for_its_registered_server(document: Document) -> None:
    signer = IdentitySigner(
        generate_signing_key(), door_names=frozenset({"records"}), doors=(REGISTRATION,)
    )
    with pytest.raises(ReservedAudience, match="receiver registration differs"):
        signer.door_token(REGISTRATION, "discord:19", NOW, document)


@pytest.mark.parametrize(
    ("tool", "status"),
    [("google_workspace_read", 200), ("summary", 403)],
)
async def test_owner_read_transport_only_sends_drive_search(tool, status):
    server = REGISTRATION.model_copy(
        update={
            "door": REGISTRATION.door.model_copy(
                update={"tools": (*REGISTRATION.door.tools, ("google_workspace_read", "read"))}
            )
        }
    )
    key = generate_signing_key()
    signer = IdentitySigner(key, door_names=frozenset({server.name}), doors=(server,))
    receiver = Door(
        server.name,
        [key.public_key()],
        workspace="discord:19",
        spent=MemorySpentIds(NOW.timestamp),
        tools=server.door.tools,
        clock=NOW.timestamp,
    )
    document = Document(
        server.name,
        UnattendedCaller("routine", Person("360fdee0-9f31-4db4-bacc-4e2466ba728d")),
        OwnerRead(),
        Placed("private", None, None, 17, (), History(), private_coverage="checked"),
    )
    sent = []

    async def answer(request):
        sent.append(request)
        envelope = json.loads(request.content)
        identity = await receiver.token(request.headers["authorization"], envelope["method"])
        assert receiver.call(identity, envelope["params"]).document == document
        return httpx.Response(200, content=RESULT, headers={"content-type": "application/json"})

    body = json.loads(CALL)
    body["params"]["name"] = tool
    reply = await buffer_door_reply(
        DoorRequest(body, "2025-06-18"),
        server,
        signer,
        "discord:19",
        NOW,
        document,
        transport=httpx.MockTransport(answer),
    )
    assert reply.status == status
    assert len(sent) == (status == 200)


async def test_receiver_disconnect_discards_an_incomplete_answer() -> None:
    class InterruptedAnswer(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'data: {"jsonrpc":"2.0","id":9,"result":{"private":"partial'
            raise httpx.ReadError("receiver connection closed")

    async def respond(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=InterruptedAnswer(), headers={"content-type": SSE})

    async with _mounted_sender(httpx.MockTransport(respond)) as (client, buffered):
        response = await client.post(PATH, content=CALL)
    assert (response.status_code, response.content) == (502, b"")
    assert buffered[0].answer is None


@pytest.mark.parametrize(
    ("body", "status", "names"),
    [
        ({"tools": [{"name": "summary", "inputSchema": {"type": "object"}}]}, 200, ["summary"]),
        (
            {
                "tools": [
                    {"name": "summary", "inputSchema": {"type": "object"}},
                    {"name": "rewrite"},
                    {"name": "other"},
                ]
            },
            200,
            ["summary"],
        ),
        ({"tools": []}, 200, []),
        ({"tools": [], "nextCursor": "more"}, 502, []),
        ({"tools": [{"name": "summary"}, {"name": "summary"}]}, 502, []),
    ],
)
async def test_a_catalogue_is_complete_and_exposes_only_declared_reads(body, status, names):
    def respond(request: httpx.Request) -> httpx.Response:
        assert json.loads(request.content) == {"jsonrpc": "2.0", "id": 9, "method": "tools/list"}
        token = request.headers["authorization"].removeprefix("Bearer ")
        assert "aud_sha" not in jwt.decode(token, options={"verify_signature": False})
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 9, "result": body})

    async with _mounted_sender(httpx.MockTransport(respond), document=None) as (client, _):
        response = await client.post(PATH, content=LIST)
    assert response.status_code == status
    if names:
        assert response.content == (
            b'{"jsonrpc":"2.0","id":9,"result":{"tools":'
            b'[{"name":"summary","inputSchema":{"type":"object"}}]}}'
        )
    elif status == 200:
        assert response.content == b'{"jsonrpc":"2.0","id":9,"result":{"tools":[]}}'
    else:
        assert response.content == b""


@pytest.mark.parametrize(
    ("response", "protocol", "expected"),
    [
        (httpx.Response(302, headers={"location": "https://other.example/mcp"}), None, 502),
        (httpx.Response(200, headers={"mcp-session-id": "foreign"}, json={}), None, 502),
        (httpx.Response(200, headers={"content-encoding": "gzip"}), None, 502),
        (httpx.Response(200), "2024-11-05", 200),
        (httpx.Response(200), "2025-03-26", 200),
        (httpx.Response(202), "2025-06-18", 202),
        (httpx.Response(204), "2025-11-25", 204),
        (httpx.Response(204), None, 204),
        (httpx.Response(500), None, 502),
        (httpx.Response(202, content=b"unexpected"), None, 502),
        (httpx.Response(204), "invalid", 400),
    ],
)
async def test_notification_only_accepts_stateless_empty_acknowledgement(
    response, protocol, expected
):
    sent = []

    def respond(request: httpx.Request) -> httpx.Response:
        sent.append(
            (
                request.method,
                str(request.url),
                json.loads(request.content),
                request.headers["mcp-protocol-version"],
            )
        )
        return response

    async with _mounted_sender(httpx.MockTransport(respond), document=None) as (client, _):
        answer = await client.post(
            PATH,
            content=b'{"jsonrpc":"2.0","method":"notifications/initialized"}',
            headers={} if protocol is None else {"MCP-Protocol-Version": protocol},
        )
    assert (answer.status_code, answer.content) == (expected, b"")
    assert sent == (
        []
        if expected == 400
        else [
            (
                "POST",
                "https://records.example/mcp",
                {"jsonrpc": "2.0", "method": "notifications/initialized"},
                protocol if protocol is not None else "2025-06-18",
            )
        ]
    )


async def test_registered_signer_and_mounted_receiver_agree_on_exact_claims():
    key = generate_signing_key()
    signer = IdentitySigner(key, door_names=frozenset({"records"}), doors=(REGISTRATION,))
    receiver = Door(
        "records",
        [key.public_key()],
        workspace="discord:19",
        spent=MemorySpentIds(NOW.timestamp),
        tools=(("summary", "read"),),
        clock=NOW.timestamp,
    )
    seen = []

    async def receive(request: Request) -> Response:
        authorization = request.headers["authorization"]
        envelope = await request.json()
        seen.append((authorization, envelope, dict(request.headers)))
        try:
            caller = await receiver.token(authorization, envelope["method"])
            assert envelope["params"]["_meta"] == {"daimon/audience": AUDIENCE}
            call = receiver.recheck(receiver.call(caller, envelope["params"]), "summary")
            return JSONResponse(
                {
                    "jsonrpc": "2.0",
                    "id": envelope["id"],
                    "result": {
                        "content": [{"type": "text", "text": str(4 * int(call.arguments["count"]))}]
                    },
                }
            )
        except Refused as refusal:
            return JSONResponse({"error": refusal.code}, status_code=401)

    mounted = Starlette(routes=[Route("/mcp", receive, methods=["POST"])])
    out = httpx.ASGITransport(app=mounted)
    receives = []
    async with _mounted_sender(out, signer=signer, prefix="/edge", receives=receives) as (
        client,
        buffered,
    ):
        with capture_logs() as logs:
            for _ in range(2):
                response = await client.post(
                    "/edge" + PATH,
                    content=CALL,
                    headers={
                        "authorization": "Bearer unrelated",
                        "cookie": "private=value",
                        "forwarded": "host=other.example;proto=http",
                        "x-forwarded-host": "other.example",
                        "mcp-session-id": "foreign",
                        "x-example": "private",
                        "content-type": "text/plain",
                    },
                )
                assert (response.status_code, response.content) == (200, RESULT)

    assert [(message["body"], message["more_body"]) for message in receives] == [
        (CALL, True),
        (b"", False),
        (CALL, True),
        (b"", False),
    ]
    ids = []
    for (authorization, envelope, headers), reply in zip(seen, buffered, strict=True):
        token = authorization.removeprefix("Bearer ")
        assert jwt.get_unverified_header(token) == {
            "typ": "JWT",
            "alg": "EdDSA",
            "kid": key_id(key.public_key()),
        }
        claims = jwt.decode(
            token,
            key.public_key(),
            algorithms=["EdDSA"],
            audience="records",
            options={"verify_exp": False, "verify_iat": False},
        )
        issued = int(NOW.timestamp())
        ids.append(claims["jti"])
        assert claims == {
            "iss": "daimon",
            "aud": "records",
            "ws": "discord:19",
            "iat": issued,
            "exp": issued + 120,
            "aud_sha": _sha256(AUDIENCE),
            "jti": ids[-1],
        }
        assert (reply.call_id_digest, reply.audience) == (_sha256(ids[-1]), AUDIENCE)
        assert envelope == {
            "jsonrpc": "2.0",
            "id": 9,
            "method": "tools/call",
            "params": {
                "name": "summary",
                "arguments": {"count": 7},
                "_meta": {"daimon/audience": AUDIENCE},
            },
        }
        assert authorization != "Bearer unrelated"
        assert headers["content-type"] == "application/json"
        assert headers["accept"] == "application/json, text/event-stream"
        assert headers["accept-encoding"] == "identity"
        assert headers["mcp-protocol-version"] == "2025-06-18"
        assert not {"cookie", "forwarded", "x-forwarded-host", "mcp-session-id", "x-example"} & set(
            headers
        )
    assert len(set(ids)) == 2
    assert [(entry["event"], entry["call_id_digest"]) for entry in logs] == [
        ("door.read_signed", _sha256(ids[0])),
        ("door.read_signed", _sha256(ids[1])),
    ]
    first_auth, first_envelope, _ = seen[0]
    async with httpx.AsyncClient(transport=out) as client:
        replay = await client.post(
            REGISTRATION.url, json=first_envelope, headers={"Authorization": first_auth}
        )
        assert (replay.status_code, replay.json()) == (401, {"error": "already_used"})
        for changes, expected in (
            ({"iss": "other"}, "bad_token"),
            ({"aud": "other"}, "bad_token"),
            ({"ws": "discord:20"}, "other_workspace"),
            ({"aud_sha": "other"}, "document_not_signed"),
            ({"exp": issued}, "bad_token"),
        ):
            token = jwt.encode(
                claims | changes | {"jti": expected + str(changes)},
                key,
                algorithm="EdDSA",
                headers={"kid": key_id(key.public_key())},
            )
            rejected = await client.post(
                REGISTRATION.url, json=first_envelope, headers={"Authorization": f"Bearer {token}"}
            )
            assert (rejected.status_code, rejected.json()) == (401, {"error": expected})
        wrong_key = jwt.encode(
            claims | {"jti": "untrusted"},
            generate_signing_key(),
            algorithm="EdDSA",
            headers={"kid": key_id(key.public_key())},
        )
        rejected = await client.post(
            REGISTRATION.url, json=first_envelope, headers={"Authorization": f"Bearer {wrong_key}"}
        )
        assert (rejected.status_code, rejected.json()) == (401, {"error": "bad_token"})
        wrong_method = await client.post(
            REGISTRATION.url, content=LIST, headers={"Authorization": first_auth}
        )
        assert (wrong_method.status_code, wrong_method.json()) == (401, {"error": "bad_token"})


async def test_wrong_signing_workspace_or_registration_never_contacts_receiver():
    wire = httpx.MockTransport(lambda _: pytest.fail("the receiver was contacted"))
    signer = IdentitySigner(generate_signing_key(), door_names=frozenset({"records"}))
    for options in ({"signer": signer}, {"workspace": "discord:20"}):
        async with _mounted_sender(wire, **options) as (client, _):
            response = await client.post(PATH, content=CALL)
        assert (response.status_code, response.content) == (503, b"")


@pytest.mark.parametrize("error", [httpx.ReadTimeout, asyncio.CancelledError])
async def test_receiver_transport_does_not_repeat_an_interrupted_exchange(error):
    attempts = []

    def respond(request):
        attempts.append(request)
        raise error("interrupted")

    async with _mounted_sender(httpx.MockTransport(respond)) as (client, _):
        if error is asyncio.CancelledError:
            with pytest.raises(asyncio.CancelledError):
                await client.post(PATH, content=CALL)
        else:
            response = await client.post(PATH, content=CALL)
            assert (response.status_code, response.content) == (502, b"")
    assert len(attempts) == 1


def _direct_answer(method, answer, *, status=200, request_id=9):
    body = {"jsonrpc": "2.0", "method": method}
    if request_id is not None:
        body["id"] = request_id
    if method == "tools/call":
        body["params"] = {"name": "summary", "arguments": {}}
    reply = BufferedDoorReply(status, answer, "private-digest", "private-audience")
    private = deepcopy(reply)
    try:
        return public_door_answer(DoorRequest(body, "2025-06-18"), reply)
    finally:
        assert reply == private


def _result(value):
    return {"jsonrpc": "2.0", "id": 9, "result": value}


def _error(value):
    return {"jsonrpc": "2.0", "id": 9, "error": value}


@pytest.mark.parametrize("method", ["initialize", "ping", "tools/list"])
async def test_public_error_retains_only_code_and_message(method):
    async with _mounted_sender(
        httpx.MockTransport(
            lambda _: httpx.Response(200, content=PRIVATE_ERROR, headers={"content-type": JSON})
        ),
        document=None,
    ) as (client, private):
        body = INIT if method == "initialize" else {"jsonrpc": "2.0", "id": 9, "method": method}
        response = await client.post(PATH, json=body)
    assert (response.status_code, response.content) == (200, ERROR)
    assert private[0].answer == json.loads(PRIVATE_ERROR)


@pytest.mark.parametrize(
    ("answer", "request_id", "status"),
    [
        pytest.param(_error({"code": True, "message": "read failed"}), 9, 200, id="boolean-code"),
        *[
            (_error({"code": code, "message": "read failed"}), 9, 200)
            for code in (-32000.0, "-32000", None)
        ],
        (_error({"code": -32000}), 9, 200),
        (_error({"code": -32000, "message": 1}), 9, 200),
        (_result({"content": []}) | {"id": "9"}, 9, 200),
        (_result({"content": []}) | {"id": True}, 1, 200),
        (_result({"content": []}) | {"error": {}}, 9, 200),
        ({"jsonrpc": "2.0", "id": 9}, 9, 200),
        (_result({"content": []}) | {"jsonrpc": "1.0"}, 9, 200),
        (_result(None), 9, 200),
        *[(_result({"content": []}), 9, status) for status in (202, 204, 502)],
        (None, 9, 200),
    ],
)
async def test_public_answer_rejects_invalid_envelope(answer, request_id, status):
    with pytest.raises(ValueError, match="^invalid receiver response$"):
        _direct_answer("tools/call", answer, request_id=request_id, status=status)
    if status == 200 and answer is not None:
        async with _mounted_sender(
            httpx.MockTransport(lambda _: httpx.Response(200, json=answer))
        ) as (client, _):
            response = await client.post(
                PATH, content=CALL.replace(b'"id":9', f'"id":{request_id}'.encode())
            )
        assert (response.status_code, response.content) == (502, b"")


@pytest.mark.parametrize("status", [200, 202, 204, 502])
def test_direct_notification_requires_a_successful_empty_buffer(status):
    if status != 502:
        assert (
            _direct_answer("notifications/initialized", None, request_id=None, status=status)
            is None
        )
    else:
        with pytest.raises(ValueError, match="^invalid receiver response$"):
            _direct_answer("notifications/initialized", None, request_id=None, status=status)
    with pytest.raises(ValueError, match="^invalid receiver response$"):
        _direct_answer("notifications/initialized", {}, request_id=None, status=status)


STRUCTURED = {
    "count": 28,
    "HeAdErS": ["Subject"],
    "_meta": {"daimon/withheld": True, "daimon/link": "https://internal"},
    "daimon/audience": "private",
    "rows": [
        {
            "name": "summary",
            "audience": "staff",
            "withheld": 12,
            "privateComparison": {"result": "prior quarter"},
            "authorization": "approved",
            "headers": {"Authorization": "column title"},
            "detail": [[{"AUTHORIZATION": "pending", "_meta": 1}]],
            "_meta": None,
            "daimon/link": "private",
            "link": "https://public",
            "token": "ordinary",
        },
        [{"daimon/withheld": True, "count": 7}, {"_meta": {"example/extra": 1}}],
    ],
    "metadata": {"example/extra": 7},
    "Daimon/link": "ordinary",
    "nullValue": None,
}
PUBLIC_STRUCTURED = {
    "count": 28,
    "HeAdErS": ["Subject"],
    "rows": [
        {
            "name": "summary",
            "audience": "staff",
            "withheld": 12,
            "privateComparison": {"result": "prior quarter"},
            "authorization": "approved",
            "headers": {"Authorization": "column title"},
            "detail": [[{"AUTHORIZATION": "pending"}]],
            "link": "https://public",
            "token": "ordinary",
        },
        [{"count": 7}, {}],
    ],
    "metadata": {"example/extra": 7},
    "Daimon/link": "ordinary",
    "nullValue": None,
}


async def test_public_structured_data_keeps_ordinary_values_and_strips_nested_metadata():
    text = '{"_meta":{"daimon/link":"example"}}'
    private = _result(
        {
            "content": [{"type": "text", "text": text}],
            "structuredContent": STRUCTURED,
            "isError": True,
        }
    )
    expected = _result(
        {
            "content": [{"type": "text", "text": text}],
            "structuredContent": PUBLIC_STRUCTURED,
            "isError": True,
        }
    )
    async with _mounted_sender(
        httpx.MockTransport(lambda _: httpx.Response(200, json=private))
    ) as (client, _):
        response = await client.post(PATH, content=CALL)
    assert (response.status_code, response.json()) == (200, expected)


def test_public_structured_data_does_not_share_mutable_values():
    private = _result({"content": [], "structuredContent": deepcopy(STRUCTURED)})
    original = deepcopy(private)
    expected = _result({"content": [], "structuredContent": PUBLIC_STRUCTURED})
    public = _direct_answer("tools/call", private)
    assert public == expected
    rows = public["result"]["structuredContent"]["rows"]
    rows[0]["name"] = "changed"
    rows[1].append({})
    assert private == original

    public = _direct_answer("tools/call", private)
    private["result"]["structuredContent"]["rows"][0]["name"] = "changed"
    private["result"]["structuredContent"]["rows"][1].append({})
    assert public == expected


@pytest.mark.parametrize(
    "result",
    [
        {},
        {"isError": True},
        {"structuredContent": {"count": 28}},
        {"content": None},
        {"content": {}},
        *[{"content": [], "isError": value} for value in (0, None, "false")],
        *[{"content": [], "structuredContent": value} for value in (None, [], "28", 28)],
    ],
)
async def test_malformed_tool_results_are_not_partially_released(result):
    async with _mounted_sender(
        httpx.MockTransport(lambda _: httpx.Response(200, json=_result(result)))
    ) as (client, _):
        response = await client.post(PATH, content=CALL)
    assert (response.status_code, response.content) == (502, b"")


INIT_RESULT = {
    "protocolVersion": "2025-06-18",
    "capabilities": {"tools": {"listChanged": True}, "resources": {}},
    "serverInfo": {"name": "records", "version": "1", "extra": "private"},
    "instructions": "private",
    "_meta": {},
}


@pytest.mark.parametrize(
    "body",
    [
        {k: v for k, v in INIT.items() if k != "params"},
        *[
            INIT | {"params": params}
            for params in (
                None,
                {},
                *[{k: v for k, v in INIT_PARAMS.items() if k != field} for field in INIT_PARAMS],
                INIT_PARAMS | {"protocolVersion": 1},
                INIT_PARAMS | {"capabilities": []},
                INIT_PARAMS | {"clientInfo": []},
                INIT_PARAMS | {"clientInfo": {"name": "editor"}},
                INIT_PARAMS | {"clientInfo": {"version": "1"}},
                INIT_PARAMS | {"clientInfo": {"name": 1, "version": "1"}},
                INIT_PARAMS | {"clientInfo": {"name": "editor", "version": 1}},
            )
        ],
        json.loads(LIST) | {"params": {"extra": "ignored"}},
        json.loads(LIST) | {"params": {"cursor": "more", "_meta": {}}},
        INIT | {"extra": "ignored"},
    ],
)
async def test_bad_discovery_stops_before_signing(body, monkeypatch):
    signer = _test_signer()
    monkeypatch.setattr(signer, "door_token", lambda *_: pytest.fail("signed"))
    wire = httpx.MockTransport(lambda _: pytest.fail("sent"))
    async with _mounted_sender(wire, signer=signer, document=None) as (client, _):
        response = await client.post(PATH, json=body)
    assert (response.status_code, response.content) == (400, b"")
    request = DoorRequest(body, "2025-06-18")
    assert await buffer_door_reply(
        request, REGISTRATION, signer, "discord:19", NOW, None, transport=wire
    ) == BufferedDoorReply(400)


def _capture(sent: list[httpx.Request], version: str = "2025-06-18") -> httpx.MockTransport:
    def respond(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        envelope = json.loads(request.content)
        if "id" not in envelope:
            return httpx.Response(202)
        result = {
            "initialize": INIT_RESULT | {"protocolVersion": version},
            "tools/list": {"tools": []},
        }.get(envelope["method"], {})
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": envelope["id"], "result": result})

    return httpx.MockTransport(respond)


@pytest.mark.parametrize(
    ("body", "forwarded"),
    [
        (INIT | {"params": INIT_PARAMS | {"_meta": {}}}, INIT),
        (
            {"jsonrpc": "2.0", "id": 9, "method": "ping", "params": {"_meta": None}},
            {"jsonrpc": "2.0", "id": 9, "method": "ping"},
        ),
        (
            {"jsonrpc": "2.0", "method": "notifications/initialized", "params": {"_meta": []}},
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
        ),
        (
            json.loads(LIST) | {"params": {"_meta": {"progressToken": 1}}},
            json.loads(LIST) | {"params": {}},
        ),
    ],
    ids=["initialize", "ping", "notification", "list"],
)
async def test_caller_metadata_is_accepted_and_never_forwarded(body, forwarded):
    sent: list[httpx.Request] = []
    async with _mounted_sender(_capture(sent), document=None) as (client, _):
        response = await client.post(PATH, json=body)
    assert response.status_code == (200 if "id" in body else 202)
    direct = await buffer_door_reply(
        DoorRequest(body, "2025-06-18"),
        REGISTRATION,
        _test_signer(),
        "discord:19",
        NOW,
        None,
        transport=_capture(sent),
    )
    assert direct.status == response.status_code
    assert [json.loads(request.content) for request in sent] == [forwarded, forwarded]


@pytest.mark.parametrize(
    "metadata",
    [{"daimon/audience": "caller-value", "progressToken": 1}, "caller-value", None],
    ids=["audience", "string", "null"],
)
async def test_caller_metadata_on_a_call_is_replaced_by_the_signed_audience(metadata):
    body = json.loads(CALL)
    body["params"]["_meta"] = metadata
    sent: list[httpx.Request] = []
    async with _mounted_sender(_capture(sent)) as (client, _):
        await client.post(PATH, json=body)
    (request,) = sent
    assert json.loads(request.content)["params"] == {
        "name": "summary",
        "arguments": {"count": 7},
        "_meta": {"daimon/audience": AUDIENCE},
    }


@pytest.mark.parametrize("header", ["2025-06-18", "2099-01-01"])
async def test_unknown_initialize_version_is_settled_on_one_both_sides_support(header):
    """Daimon asks for its newest version, and the client goes on with the receiver's."""
    sent: list[httpx.Request] = []
    async with _mounted_sender(_capture(sent, "2025-03-26"), document=None) as (client, _):
        response = await client.post(
            PATH,
            json=INIT | {"params": INIT_PARAMS | {"protocolVersion": "2099-01-01"}},
            headers={"MCP-Protocol-Version": header},
        )
        assert response.status_code == 200
        agreed = response.json()["result"]["protocolVersion"]
        assert agreed == "2025-03-26"
        listed = await client.post(PATH, content=LIST, headers={"MCP-Protocol-Version": agreed})
    assert (listed.status_code, listed.json()["result"]) == (200, {"tools": []})
    first, second = sent
    assert json.loads(first.content) == INIT
    assert first.headers["mcp-protocol-version"] == INIT_PARAMS["protocolVersion"] == "2025-11-25"
    assert second.headers["mcp-protocol-version"] == "2025-03-26"


async def test_an_initialize_answer_in_an_unsupported_version_is_refused():
    sent: list[httpx.Request] = []
    async with _mounted_sender(_capture(sent, "2099-01-01"), document=None) as (client, _):
        response = await client.post(PATH, json=INIT)
    assert (response.status_code, response.content) == (502, b"")
    assert len(sent) == 1


@pytest.mark.parametrize(
    "content",
    [CALL, LIST, b'{"jsonrpc":"2.0","id":9,"method":"ping"}'],
    ids=["call", "list", "ping"],
)
async def test_unknown_protocol_header_is_refused_after_initialization(content):
    async with _mounted_sender(httpx.MockTransport(lambda _: pytest.fail("sent"))) as (client, _):
        response = await client.post(
            PATH, content=content, headers={"MCP-Protocol-Version": "2099-01-01"}
        )
    assert (response.status_code, response.content) == (400, b"")


async def test_direct_bad_protocol_stops_before_signing(monkeypatch):
    signer = _test_signer()
    monkeypatch.setattr(signer, "door_token", lambda *_: pytest.fail("signed"))
    wire = httpx.MockTransport(lambda _: pytest.fail("sent"))
    request = DoorRequest(INIT, "unsupported")
    assert await buffer_door_reply(
        request, REGISTRATION, signer, "discord:19", NOW, None, transport=wire
    ) == BufferedDoorReply(400)


class _IntSubclass(int):
    pass


class _FloatSubclass(float):
    pass


class _StringSubclass(str):
    pass


class _DictSubclass(dict):
    pass


class _ListSubclass(list):
    pass


_INT_DIGIT_LIMIT = sys.get_int_max_str_digits()


@pytest.mark.parametrize(
    ("case", "value"),
    [
        ("nan", float("nan")),
        ("positive-infinity", float("inf")),
        ("negative-infinity", float("-inf")),
        ("string-value", "\ud800"),
        ("string-key", {"\ud800": None}),
        ("numeric-key", {1: None}),
        ("tuple", (7,)),
        ("cycle", None),
        ("deep", None),
        ("bytes", b"example"),
        ("int-subclass", _IntSubclass(1)),
        ("float-subclass", _FloatSubclass(1)),
        ("str-subclass", _StringSubclass("example")),
        ("dict-subclass", _DictSubclass()),
        ("list-subclass", _ListSubclass()),
        ("key-subclass", {_StringSubclass("count"): 7}),
        ("root-subclass", None),
        ("discarded-field", _IntSubclass(1)),
        ("invalid-id", "\ud800"),
        ("boolean-id", True),
        ("invalid-client-name", "\ud800"),
        *(
            [
                ("positive-over-limit", 10**_INT_DIGIT_LIMIT),
                ("negative-over-limit", -(10**_INT_DIGIT_LIMIT)),
            ]
            if _INT_DIGIT_LIMIT
            else []
        ),
    ],
    ids=[
        "nan",
        "positive-infinity",
        "negative-infinity",
        "string-value",
        "string-key",
        "numeric-key",
        "tuple",
        "cycle",
        "deep",
        "bytes",
        "int-subclass",
        "float-subclass",
        "str-subclass",
        "dict-subclass",
        "list-subclass",
        "key-subclass",
        "root-subclass",
        "discarded-field",
        "invalid-id",
        "boolean-id",
        "invalid-client-name",
        *(["positive-over-limit", "negative-over-limit"] if _INT_DIGIT_LIMIT else []),
    ],
)
async def test_direct_invalid_json_stops_before_signing(case, value, monkeypatch):
    document = DOCUMENT
    body = json.loads(CALL)
    if case == "cycle":
        value = []
        value.append(value)
    if case == "deep":
        for _ in range(sys.getrecursionlimit() + 1):
            value = [value]
    nested = [value]
    if case == "invalid-client-name":
        body = INIT | {"params": INIT_PARAMS | {"clientInfo": {"name": value, "version": "1"}}}
        document = None
    elif case == "discarded-field":
        body = {"jsonrpc": "2.0", "id": 9, "method": "ping", "params": {"ignored": nested}}
        document = None
    else:
        body["params"]["arguments"]["nested"] = nested
        if case in ("invalid-id", "boolean-id"):
            body["id"] = value
        if case == "root-subclass":
            body = _DictSubclass(body)

    signer = _test_signer()
    monkeypatch.setattr(
        signer, "door_token", lambda *_: pytest.fail("invalid JSON reached signing")
    )
    wire = httpx.MockTransport(lambda _: pytest.fail("invalid JSON reached the receiver"))
    request = DoorRequest(body, "2025-06-18")
    with capture_logs() as logs:
        reply = await buffer_door_reply(
            request, REGISTRATION, signer, "discord:19", NOW, document, transport=wire
        )
    assert reply == BufferedDoorReply(400)
    assert request.body is body
    if case in ("cycle", "deep"):
        assert body["params"]["arguments"]["nested"] is nested
        assert nested[0] is value
        if case == "cycle":
            assert value[0] is value
    assert not [event for event in logs if event["event"] == "door.read_signed"]


async def test_direct_json_preserves_valid_argument_bytes():
    exponent = _INT_DIGIT_LIMIT - 1 if _INT_DIGIT_LIMIT else 5000
    magnitude = 10**exponent
    numerals = b"1" + b"0" * exponent
    inner = ["é", None, {"_meta": "business"}]
    args = {
        "values": [True, False, 0, 1, 1.0, -0.0, sys.float_info.max, magnitude, -magnitude],
        "left": inner,
        "right": inner,
    }
    encoded_args = (
        b'{"values":[true,false,0,1,1.0,-0.0,1.7976931348623157e+308,'
        + numerals
        + b",-"
        + numerals
        + b'],"left":["\xc3\xa9",null,{"_meta":"business"}],'
        b'"right":["\xc3\xa9",null,{"_meta":"business"}]}'
    )
    body = json.loads(CALL)
    body["params"]["arguments"] = args
    original = deepcopy(body)
    seen = []

    def respond(request):
        seen.append(request.content)
        return httpx.Response(200, content=RESULT, headers={"content-type": JSON})

    wire = httpx.MockTransport(respond)
    reply = await buffer_door_reply(
        DoorRequest(body, "2025-06-18"),
        REGISTRATION,
        _test_signer(),
        "discord:19",
        NOW,
        DOCUMENT,
        transport=wire,
    )
    assert reply.status == 200
    assert len(seen) == 1
    assert b'"arguments":' + encoded_args + b',"_meta":' in seen[0]
    assert body == original
    assert args["left"] is args["right"] is inner

    deep = b"[" * 128 + b"null" + b"]" * 128
    wire_body = CALL.replace(b'{"count":7}', b'{"depth":' + deep + b"}")
    async with _mounted_sender(wire) as (client, _):
        response = await client.post(PATH, content=wire_body)
    assert (response.status_code, response.content) == (200, RESULT)
    assert len(seen) == 2
    assert b'"arguments":{"depth":' + deep + b'},"_meta":' in seen[1]


@pytest.mark.parametrize(
    ("sign_by", "after_validation", "status"),
    [
        pytest.param(10.0, 10.0, 503, id="equal"),
        pytest.param(float("nan"), 9.0, 503, id="nan"),
        pytest.param(10.0, 9.999, 200, id="before"),
    ],
)
async def test_sender_checks_deadline_after_validation(
    sign_by, after_validation, status, monkeypatch
):
    clock = 9.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: clock)
    real_request_body = door_transport._request_body

    def validate(body):
        nonlocal clock
        normalized = real_request_body(body)
        clock = after_validation
        return normalized

    monkeypatch.setattr(door_transport, "_request_body", validate)
    signer = _test_signer()
    real_sign = signer.door_token
    signatures = []
    posts = []

    def sign(*args):
        assert status == 200, "expired signing authority reached the signer"
        signatures.append(clock)
        return real_sign(*args)

    def respond(request):
        posts.append(request)
        return httpx.Response(200, content=RESULT, headers={"content-type": JSON})

    monkeypatch.setattr(signer, "door_token", sign)
    with capture_logs() as logs:
        reply = await buffer_door_reply(
            DoorRequest(json.loads(CALL), "2025-06-18"),
            REGISTRATION,
            signer,
            "discord:19",
            NOW,
            DOCUMENT,
            transport=httpx.MockTransport(respond),
            sign_by=sign_by,
        )
    assert reply.status == status
    count = int(status == 200)
    assert len(signatures) == len(posts) == count
    assert len([event for event in logs if event["event"] == "door.read_signed"]) == count


@pytest.mark.parametrize(
    "expected",
    [
        INIT,
        {"jsonrpc": "2.0", "method": "ping", "id": 0},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
    ],
)
async def test_only_protocol_fields_reach_the_receiver(expected):
    params = {
        "identity": "ignored",
        "clientInfo": {"name": "editor", "version": "1", "title": "ignored"},
        "capabilities": {"roots": {"listChanged": True}},
        "protocolVersion": "2025-11-25",
    }
    source = expected | {"params": params}
    before = deepcopy(source)
    seen = []

    def respond(request):
        seen.append(json.loads(request.content))
        version = "2025-11-25" if expected == INIT else "2025-06-18"
        assert request.headers["mcp-protocol-version"] == version
        if "id" not in expected:
            return httpx.Response(204)
        result = INIT_RESULT if expected == INIT else {}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": expected["id"], "result": result})

    wire = httpx.MockTransport(respond)
    status = 200 if "id" in expected else 204
    async with _mounted_sender(wire, document=None) as (client, _):
        response = await client.post(PATH, json=source)
    assert response.status_code == status
    assert seen == [expected]
    direct = await buffer_door_reply(
        DoorRequest(source, "2025-06-18"),
        REGISTRATION,
        _test_signer(),
        "discord:19",
        NOW,
        None,
        transport=wire,
    )
    assert direct.status == status
    assert seen == [expected, expected]
    assert source == before


@pytest.mark.parametrize("with_tools", [True, False])
async def test_public_initialization_keeps_only_stateless_tool_capability(with_tools):
    result = deepcopy(INIT_RESULT)
    if not with_tools:
        del result["capabilities"]["tools"]
    async with _mounted_sender(
        httpx.MockTransport(lambda _: httpx.Response(200, json=_result(result))), document=None
    ) as (client, _):
        response = await client.post(PATH, json=INIT)
    assert (response.status_code, response.json()) == (
        200,
        _result(
            {
                "protocolVersion": "2025-06-18",
                "capabilities": {"tools": {}} if with_tools else {},
                "serverInfo": {"name": "records", "version": "1"},
            }
        ),
    )


@pytest.mark.parametrize(
    "result",
    [
        pytest.param(INIT_RESULT | {"capabilities": {"tools": True}}, id="boolean-tools"),
        *[INIT_RESULT | {"capabilities": {"tools": value}} for value in (False, None, [], "yes")],
        *[
            {key: value for key, value in INIT_RESULT.items() if key != field}
            for field in ("protocolVersion", "capabilities", "serverInfo")
        ],
        INIT_RESULT | {"protocolVersion": 1},
        INIT_RESULT | {"capabilities": []},
        INIT_RESULT | {"serverInfo": []},
        *[
            INIT_RESULT | {"serverInfo": info}
            for info in (
                {"name": "records"},
                {"version": "1"},
                {"name": 1, "version": "1"},
                {"name": "records", "version": 1},
            )
        ],
    ],
)
async def test_public_initialization_rejects_invalid_retained_fields(result):
    async with _mounted_sender(
        httpx.MockTransport(lambda _: httpx.Response(200, json=_result(result))), document=None
    ) as (client, _):
        response = await client.post(PATH, json=INIT)
    assert (response.status_code, response.content) == (502, b"")


async def test_public_ping_only_acknowledges():
    async with _mounted_sender(
        httpx.MockTransport(lambda _: httpx.Response(200, json=_result({"debug": 1}))),
        document=None,
    ) as (client, _):
        response = await client.post(PATH, json={"jsonrpc": "2.0", "method": "ping", "id": 9})
    assert (response.status_code, response.content) == (
        200,
        b'{"jsonrpc":"2.0","id":9,"result":{}}',
    )


PUBLIC_TOOL = {
    "name": "summary",
    "description": "Summary",
    "inputSchema": {
        "type": "object",
        "properties": {"_meta": {"type": "string"}, "link": {"type": "string"}},
        "patternProperties": {"_meta": True},
        "$defs": {"daimon/link": {"type": "string"}},
        "definitions": {"_meta": False},
        "dependentSchemas": {"_meta": {"properties": {"daimon/link": True}}},
        "dependencies": {"_meta": ["daimon/link"], "daimon/link": True},
        "dependentRequired": {"daimon/link": ["_meta"]},
        "required": ["_meta"],
        "default": {"audience": "staff", "withheld": 12},
        "examples": [{"headers": {"Authorization": "label"}}],
        "x-groups": [{"properties": {"privateComparison": {}, "HeAdErS": {}}}],
        "authorization": {"title": "Approval"},
        "Daimon/link": "kept",
    },
    "outputSchema": {"type": "object", "properties": {"daimon/link": {"type": "string"}}},
}
LISTED_TOOL = PUBLIC_TOOL | {
    "_meta": {"daimon/link": "private"},
    "annotations": {"readOnlyHint": True},
}


async def test_complete_catalogue_survives_the_public_read_filter_privately():
    result = {
        "tools": [
            LISTED_TOOL,
            {"name": "rewrite", "inputSchema": {"type": "object", "_meta": {}}},
            {"name": "other", "inputSchema": {"type": "object"}},
        ],
        "_meta": {"private": True},
    }
    async with _mounted_sender(
        httpx.MockTransport(lambda _: httpx.Response(200, json=_result(result))), document=None
    ) as (client, private):
        response = await client.post(PATH, content=LIST)
    assert (response.status_code, response.json()) == (200, _result({"tools": [PUBLIC_TOOL]}))
    assert private[0].answer == _result({"tools": [LISTED_TOOL], "_meta": {"private": True}})
    reply = private[0]
    assert tuple(tool.name for tool in reply.catalogue) == ("summary", "rewrite", "other")
    assert tuple((tool.read_only, tool.destructive) for tool in reply.catalogue) == (
        (True, None),
        (None, None),
        (None, None),
    )
    assert "catalogue=" not in repr(reply)
    assert reply == BufferedDoorReply(reply.status, reply.answer, reply.call_id_digest)


def test_direct_catalogue_preserves_order_and_copies_schemas():
    source = _result({"tools": [{"name": "other", "inputSchema": {}}, deepcopy(LISTED_TOOL)]})
    original = deepcopy(source)
    value = _direct_answer("tools/list", source)
    assert value == _result({"tools": [{"name": "other", "inputSchema": {}}, PUBLIC_TOOL]})
    value["result"]["tools"][1]["inputSchema"]["properties"]["_meta"]["type"] = "integer"
    assert source == original


@pytest.mark.parametrize(
    "result",
    [
        *[
            {"tools": [LISTED_TOOL | {field: {"type": "object"} | fragment}]}
            for field in ("inputSchema", "outputSchema")
            for fragment in (
                {"_meta": {}},
                {"daimon/withheld": False},
                {"properties": {"_meta": {"daimon/link": "private"}}},
                {"$defs": {"row": {"allOf": [{"items": {"_meta": None}}]}}},
                {"default": {"properties": {"_meta": {}}}},
                {"x-extra": [{"properties": {"daimon/link": {}}}]},
                {"dependencies": {"row": [{"_meta": 1}]}},
                {"dependentRequired": {"daimon/link": {}}},
            )
        ],
        pytest.param({"tools": [LISTED_TOOL], "nextCursor": None}, id="null-cursor"),
        pytest.param({"tools": [LISTED_TOOL, LISTED_TOOL]}, id="duplicate-names"),
        {},
        {"tools": {}},
        {"tools": [1]},
        {"tools": [{"inputSchema": {}}]},
        {"tools": [{"name": 1, "inputSchema": {}}]},
        {"tools": [{"name": "summary"}]},
        {"tools": [{"name": "summary", "inputSchema": []}]},
        {"tools": [LISTED_TOOL | {"outputSchema": None}]},
        {"tools": [LISTED_TOOL | {"description": 1}]},
    ],
)
async def test_invalid_catalogue_is_rejected_directly_and_on_the_wire(result):
    with pytest.raises(ValueError, match="^invalid receiver response$"):
        _direct_answer("tools/list", _result(result))
    async with _mounted_sender(
        httpx.MockTransport(lambda _: httpx.Response(200, json=_result(result))), document=None
    ) as (client, _):
        response = await client.post(PATH, content=LIST)
    assert (response.status_code, response.content) == (502, b"")


PUBLIC_BLOCKS = [
    {"type": "text", "text": "28"},
    {"type": "image", "data": "AQ==", "mimeType": "image/png"},
    {"type": "audio", "data": "Ag==", "mimeType": "audio/wav"},
    {"type": "resource", "resource": {"uri": "file:///report", "text": "28"}},
    {
        "type": "resource",
        "resource": {
            "uri": "file:///bytes",
            "mimeType": "application/octet-stream",
            "blob": "Aw==",
        },
    },
    {"type": "resource_link", "name": "report", "uri": "https://public/report"},
    {
        "type": "resource_link",
        "name": "empty",
        "uri": "https://public/empty",
        "description": "Empty",
        "mimeType": "text/plain",
        "size": 0,
    },
]


@pytest.mark.parametrize("size", [0, 1])
async def test_public_content_keeps_only_the_defined_fields(size):
    expected = deepcopy(PUBLIC_BLOCKS)
    expected[-1]["size"] = size
    extras = {"_meta": {"private": True}, "annotations": {"private": True}, "debug": "private"}
    upstream = [block | extras for block in expected]
    for index in (3, 4):
        upstream[index]["resource"] = upstream[index]["resource"] | extras
    async with _mounted_sender(
        httpx.MockTransport(lambda _: httpx.Response(200, json=_result({"content": upstream})))
    ) as (client, _):
        response = await client.post(PATH, content=CALL)
    assert (response.status_code, response.json()) == (200, _result({"content": expected}))


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param({"uri": "file:///report", "text": "28", "blob": "Aw=="}, id="both-payloads"),
        {"uri": "file:///report"},
        {"text": "28"},
        {"blob": "Aw=="},
        None,
        [],
        *[
            block["resource"] | {field: value}
            for block in PUBLIC_BLOCKS[3:5]
            for field in block["resource"]
            for value in (1, None)
        ],
    ],
)
async def test_invalid_embedded_resource_refuses_complete_answer(payload):
    block = {"type": "resource", "resource": payload}
    result = _result({"content": [PUBLIC_BLOCKS[0], block]})
    async with _mounted_sender(httpx.MockTransport(lambda _: httpx.Response(200, json=result))) as (
        client,
        _,
    ):
        response = await client.post(PATH, content=CALL)
    assert (response.status_code, response.content) == (502, b"")


@pytest.mark.parametrize(
    "block",
    [
        1,
        {"type": "unknown"},
        {"type": "resource"},
        *[
            {k: v for k, v in block.items() if k != field}
            for block in (*PUBLIC_BLOCKS[:3], PUBLIC_BLOCKS[5])
            for field in block
        ],
        *[
            block | {field: value}
            for block in (*PUBLIC_BLOCKS[:3], PUBLIC_BLOCKS[6])
            for field in block
            if field != "size"
            for value in (1, None)
        ],
        pytest.param(PUBLIC_BLOCKS[6] | {"size": True}, id="boolean-size"),
        *[PUBLIC_BLOCKS[6] | {"size": size} for size in (False, -1, 1.0, "1", None)],
    ],
)
def test_invalid_content_block_refuses_complete_answer(block):
    with pytest.raises(ValueError, match="^invalid receiver response$"):
        _direct_answer("tools/call", _result({"content": [PUBLIC_BLOCKS[0], block]}))


def test_receiver_signs_only_card_writes_on_the_approved_write_path() -> None:
    from daimon_door import CardWrite, document_text

    signer = IdentitySigner(
        generate_signing_key(), door_names=frozenset({"records"}), doors=(REGISTRATION,)
    )
    document = replace(DOCUMENT, operation=CardWrite("proof", _sha256("rewrite")))
    with pytest.raises(ReservedAudience):
        signer.door_token(REGISTRATION, "discord:19", NOW, document)
    token, audience, _ = signer.approved_write_token(REGISTRATION, "discord:19", NOW, document)
    assert token and audience == document_text(document)
    with pytest.raises(ReservedAudience):
        signer.approved_write_token(REGISTRATION, "discord:19", NOW, DOCUMENT)


def _tool_error(**meta: str) -> BufferedDoorReply:
    result = {
        "content": [{"type": "text", "text": "No"}],
        "isError": True,
        "_meta": {f"daimon/{key}": value for key, value in meta.items()},
    }
    return BufferedDoorReply(200, {"jsonrpc": "2.0", "id": 9, "result": result})


def _rpc_error(code: int) -> BufferedDoorReply:
    error = {"code": code, "message": "No"}
    return BufferedDoorReply(200, {"jsonrpc": "2.0", "id": 9, "error": error})


@pytest.mark.parametrize(
    ("reply", "how", "outcome"),
    [
        pytest.param(BufferedDoorReply(200, json.loads(RESULT)), {}, "confirmed", id="good answer"),
        pytest.param(_tool_error(effect="unchanged"), {}, "failed", id="unchanged"),
        pytest.param(_tool_error(effect="needs_input"), {}, "failed", id="needs input"),
        pytest.param(_rpc_error(-32602), {}, "failed", id="refused before running"),
        pytest.param(None, {"sent": False}, "failed", id="not sent"),
        pytest.param(_tool_error(), {}, "uncertain", id="no mark"),
        pytest.param(_tool_error(effect="partial"), {}, "uncertain", id="partial"),
        pytest.param(_tool_error(effect="changed"), {}, "uncertain", id="changed"),
        pytest.param(_tool_error(outcome="unconfirmed"), {}, "uncertain", id="unconfirmed"),
        pytest.param(
            _tool_error(outcome="unconfirmed", effect="unchanged"),
            {},
            "uncertain",
            id="unconfirmed and unchanged",
        ),
        pytest.param(_rpc_error(-32000), {}, "uncertain", id="other error"),
        pytest.param(BufferedDoorReply(502), {}, "uncertain", id="bad status"),
        pytest.param(None, {}, "uncertain", id="no reply"),
        pytest.param(_tool_error(), {"marked": False}, "failed", id="no mark, a file edit"),
    ],
)
def test_a_steps_change_failed_only_when_nothing_changed(reply, how, outcome):
    assert edit_outcome(reply, **{"sent": True, "marked": True} | how) == outcome
