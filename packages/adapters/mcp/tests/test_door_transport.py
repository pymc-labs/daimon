"""One signed request and one buffered response through a mounted receiver."""

import base64
import hashlib
import json
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime

import httpx
import jwt
import pytest
from daimon.adapters.mcp.door_transport import buffer_door_reply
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
    Person,
    Placed,
    Read,
    Refused,
    Space,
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
PATH = "/mcp-identity/records"
CALL = b'{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"summary","arguments":{"count":7}}}'
LIST = b'{"jsonrpc":"2.0","id":9,"method":"tools/list"}'
RESULT = b'{"jsonrpc":"2.0","id":9,"result":{"content":[{"type":"text","text":"28"}]}}'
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


@asynccontextmanager
async def _mounted_sender(
    wire: httpx.AsyncBaseTransport,
    *,
    signer: IdentitySigner | None = None,
    document: Document | None = DOCUMENT,
    workspace: str = "discord:19",
    prefix: str = "",
):
    signer = signer or IdentitySigner(
        generate_signing_key(), door_names=frozenset({"records"}), doors=(REGISTRATION,)
    )
    buffered = []

    async def receive(request: Request) -> Response:
        reply = await buffer_door_reply(
            request, REGISTRATION, signer, workspace, NOW, document, transport=wire
        )
        buffered.append(reply)
        if reply.answer is None:
            return Response(status_code=reply.status)
        return JSONResponse(reply.answer, status_code=reply.status)

    inner = Starlette(routes=[Route("/mcp-identity/{name:path}", receive, methods=["GET", "POST"])])
    mounted = Starlette(routes=[Mount(prefix, app=inner)]) if prefix else inner
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=mounted), base_url="http://internal.example"
    ) as client:
        yield client, buffered


@pytest.mark.parametrize(
    ("body", "media", "status", "expected"),
    [
        (RESULT, JSON, 200, {"result": {"content": [{"type": "text", "text": "28"}]}}),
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
    def respond(request: httpx.Request) -> httpx.Response:
        assert (request.method, str(request.url)) == ("POST", "https://records.example/mcp")
        return httpx.Response(200, content=body, headers={"content-type": media})

    async with _mounted_sender(httpx.MockTransport(respond)) as (client, buffered):
        response = await client.post(PATH, content=CALL)
    assert response.status_code == status
    if expected is None:
        assert response.content == b""
    else:
        assert response.json() == {"jsonrpc": "2.0", "id": 9, **expected}
        assert buffered[0].audience == AUDIENCE


@pytest.mark.parametrize(
    ("method", "path", "body", "status"),
    [
        ("POST", PATH + "/", CALL, 503),
        ("POST", PATH + "?trace=1", CALL, 503),
        ("POST", "/mcp-identity/%72ecords", CALL, 503),
        ("POST", "/mcp-identity/other", CALL, 503),
        ("GET", PATH, CALL, 503),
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
        ("POST", PATH, CALL.replace(b'"arguments":{"count":7}', b'"_meta":{}'), 400),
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
        "batch",
        "duplicate-id",
        "boolean-id",
        "unknown-method",
        "cursor",
        "nonfinite-number",
        "duplicate-argument",
        "array-arguments",
        "caller-metadata",
        "declared-write",
        "undeclared-tool",
        "body-too-large",
        "padded-body-too-large",
        "signed-body-too-large",
    ],
)
async def test_unacceptable_requests_never_reach_the_receiver(method, path, body, status):
    async with _mounted_sender(
        httpx.MockTransport(lambda _: pytest.fail("the receiver was contacted"))
    ) as (client, _):
        response = await client.request(method, path, content=body)
    assert (response.status_code, response.content) == (status, b"")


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
    else:
        assert response.content == b""


@pytest.mark.parametrize(
    ("response", "protocol", "expected"),
    [
        (httpx.Response(302, headers={"location": "https://other.example/mcp"}), None, 502),
        (httpx.Response(200, headers={"mcp-session-id": "foreign"}, json={}), None, 502),
        (httpx.Response(200, headers={"content-encoding": "gzip"}), None, 502),
        (httpx.Response(204), None, 204),
        (httpx.Response(202, content=b"unexpected"), None, 502),
        (httpx.Response(204), "invalid", 400),
    ],
)
async def test_notification_only_accepts_stateless_empty_acknowledgement(
    response, protocol, expected
):
    sent = []

    def respond(request: httpx.Request) -> httpx.Response:
        sent.append((request.method, str(request.url), json.loads(request.content)))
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
    async with _mounted_sender(out, signer=signer, prefix="/edge") as (client, buffered):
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
                    },
                )
                assert (response.status_code, response.content) == (200, RESULT)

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
        assert not {"cookie", "forwarded", "x-forwarded-host"} & set(headers)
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
