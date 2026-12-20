"""Personal request admission and release through the shared receiver transport."""

import json
from dataclasses import replace
from datetime import UTC, datetime

import httpx
import pytest
from daimon.adapters.mcp import personal_protocol
from daimon.adapters.mcp.door_transport import (
    BufferedDoorReply,
    CatalogueUnreadable,
    DoorRequest,
    buffer_door_reply,
    parse_door_request,
)
from daimon.core.chat_history import DISCORD as WORKSPACE_PLATFORM
from daimon.core.config import DoorServer, DoorSettings
from daimon.core.mcp_identity import IdentitySigner, generate_signing_key
from daimon_door import Document, Person, PersonalCaller, Placed, Read
from starlette.requests import Request

PATH = f"/personal/{WORKSPACE_PLATFORM}/mcp-identity/19/records"
ORDINARY_PATH = "/mcp-identity/records"
WORKSPACE = f"{WORKSPACE_PLATFORM}:19"
NOW = datetime(2026, 12, 18, 12, tzinfo=UTC)
PING = b'{"jsonrpc":"2.0","id":9,"method":"ping"}'
ACK = b'{"jsonrpc":"2.0","method":"notifications/initialized"}'
TOOL_CALL = b'{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"summary"}}'
LIST = {"jsonrpc": "2.0", "id": 9, "method": "tools/list"}
READ = {"name": "summary", "inputSchema": {"type": "object"}}
WRITE = {"name": "rewrite"}
APPROVAL_WRITE = {"name": "publish"}
DECLARATION = DoorSettings(
    tools=(("summary", "read"), ("rewrite", "write"), ("publish", "needs_a_person"))
)
READ_DECLARATION = DoorSettings(tools=(("summary", "read"),))
AUTH = (b"authorization", b"Bearer example")
VERSION = (b"mcp-protocol-version", b"2025-11-25")
BAD_VERSION = (b"mcp-protocol-version", b"unsupported")
OVERFLOW = (b" " * 1_048_576, b" ")
UNREADABLE = CatalogueUnreadable()


def _request(chunks, *, path=PATH, method="POST", root="", raw_path=None, query=b"", headers=()):
    reads = []
    messages = iter(chunks)

    async def receive():
        chunk = next(messages)
        if chunk is None:
            reads.append("disconnect")
            return {"type": "http.disconnect"}
        reads.append(len(chunk))
        return {"type": "http.request", "body": chunk, "more_body": len(reads) < len(chunks)}

    scope = {
        "type": "http",
        "method": method,
        "path": path,
        "root_path": root,
        "query_string": query,
        "headers": list(headers),
    }
    if raw_path is not None:
        scope["raw_path"] = raw_path
    return Request(scope, receive), reads


def _registration(declaration):
    return DoorServer(
        name="records",
        url="https://records.example/mcp",
        issuer="example",
        audience="records",
        workspaces=frozenset({WORKSPACE}),
        door=declaration,
    )


async def _exchange(declaration, request, response, *, document=None):
    registration = _registration(declaration)
    signer = IdentitySigner(
        generate_signing_key(), door_names=frozenset({"records"}), doors=(registration,)
    )

    def respond(outbound):
        assert (outbound.method, str(outbound.url)) == ("POST", "https://records.example/mcp")
        body = json.loads(outbound.content)
        if document is not None:
            assert tuple(body["params"].pop("_meta")) == ("daimon/audience",)
        assert body == request.body
        return response

    return await buffer_door_reply(
        request,
        registration,
        signer,
        WORKSPACE,
        NOW,
        document,
        transport=httpx.MockTransport(respond),
    )


async def _listing(declaration, result):
    return await _exchange(
        declaration,
        DoorRequest(LIST, "2025-06-18"),
        httpx.Response(200, json={"jsonrpc": "2.0", "id": 9, "result": result}),
    )


@pytest.mark.parametrize(
    ("path", "raw_path", "root", "method", "query", "accepted"),
    [
        pytest.param(PATH, PATH.encode(), "", "POST", b"", True, id="without-prefix"),
        pytest.param(
            "/prefix" + PATH,
            b"/prefix" + PATH.encode(),
            "/prefix",
            "POST",
            b"",
            True,
            id="prefix-present",
        ),
        pytest.param(PATH, PATH.encode(), "/prefix", "POST", b"", True, id="prefix-stripped"),
        pytest.param(PATH, None, "", "POST", b"", False, id="missing-raw-path"),
        pytest.param(
            PATH,
            PATH.replace("/19/", "/19%2F").encode(),
            "",
            "POST",
            b"",
            False,
            id="encoded-separator",
        ),
        pytest.param(
            PATH,
            PATH.replace("/records", "/%72ecords").encode(),
            "",
            "POST",
            b"",
            False,
            id="encoded-alias",
        ),
        pytest.param(
            PATH.upper(),
            PATH.upper().encode(),
            "",
            "POST",
            b"",
            False,
            id="alternate-case",
        ),
        pytest.param(
            PATH + "/",
            PATH.encode() + b"/",
            "",
            "POST",
            b"",
            False,
            id="trailing-slash",
        ),
        pytest.param(
            PATH.replace("/19/", "/19//"),
            PATH.replace("/19/", "/19//").encode(),
            "",
            "POST",
            b"",
            False,
            id="empty-segment",
        ),
        pytest.param(PATH, PATH.encode(), "", "POST", b"value=1", False, id="query"),
        pytest.param(PATH, PATH.encode(), "", "GET", b"", False, id="wrong-method"),
        pytest.param(
            "/other" + PATH,
            b"/other" + PATH.encode(),
            "/prefix",
            "POST",
            b"",
            False,
            id="wrong-prefix",
        ),
    ],
)
async def test_personal_request_requires_its_exact_raw_path(
    path, raw_path, root, method, query, accepted
):
    request, reads = _request(
        (PING,),
        path=path,
        raw_path=raw_path,
        root=root,
        method=method,
        query=query,
        headers=() if accepted else (AUTH, AUTH, BAD_VERSION),
    )

    assert personal_protocol.canonical_personal_post(request, path=PATH) is accepted
    admitted = await personal_protocol.parse_personal_request(request, path=PATH)
    if accepted:
        assert admitted == DoorRequest({"jsonrpc": "2.0", "id": 9, "method": "ping"}, "2025-06-18")
        assert reads == [len(PING)]
    else:
        assert admitted == BufferedDoorReply(400)
        assert reads == []


@pytest.mark.parametrize(
    ("headers", "chunks", "personal", "personal_reads", "ordinary", "ordinary_reads"),
    [
        pytest.param(
            (AUTH, (b"Authorization", b"Bearer example"), BAD_VERSION),
            OVERFLOW,
            401,
            [],
            413,
            [1_048_576, 1],
            id="duplicate-auth-before-version-and-overflow",
        ),
        pytest.param(
            (VERSION, (b"MCP-Protocol-Version", b"2025-11-25")),
            OVERFLOW,
            400,
            [],
            413,
            [1_048_576, 1],
            id="duplicate-version-before-overflow",
        ),
        pytest.param(
            (BAD_VERSION,),
            (b"{",),
            400,
            [],
            400,
            [1],
            id="unsupported-version-before-json",
        ),
        pytest.param(
            (VERSION,),
            OVERFLOW,
            413,
            [1_048_576, 1],
            413,
            [1_048_576, 1],
            id="streamed-overflow",
        ),
        pytest.param(
            (VERSION,),
            (PING[:16], PING[16:]),
            "2025-11-25",
            [16, len(PING) - 16],
            "2025-11-25",
            [16, len(PING) - 16],
            id="chunked-request",
        ),
        pytest.param(
            ((b"MCP-Protocol-Version", b"2025-11-25"),),
            (PING,),
            "2025-11-25",
            [len(PING)],
            "2025-06-18",
            [len(PING)],
            id="header-name-case",
        ),
        pytest.param(
            (AUTH, AUTH),
            (PING,),
            401,
            [],
            "2025-06-18",
            [len(PING)],
            id="identical-bearers",
        ),
        pytest.param(
            (VERSION, VERSION),
            (PING,),
            400,
            [],
            "2025-11-25",
            [len(PING)],
            id="identical-versions",
        ),
        pytest.param(
            ((b"authorization", b"invalid"),),
            (PING,),
            "2025-06-18",
            [len(PING)],
            "2025-06-18",
            [len(PING)],
            id="single-bearer-left-to-authenticator",
        ),
        pytest.param((), (b"{",), 400, [1], 400, [1], id="malformed-json"),
        pytest.param(
            (), (b"{", None), 400, [1, "disconnect"], 400, [1, "disconnect"], id="disconnect"
        ),
        pytest.param(
            (), (b"[" + PING + b"]",), 400, [len(PING) + 2], 400, [len(PING) + 2], id="batch"
        ),
        pytest.param(
            (),
            (b'{"jsonrpc":"2.0","id":9,"method":"ping","method":"tools/list"}',),
            400,
            [62],
            400,
            [62],
            id="duplicate-member",
        ),
        pytest.param(
            (),
            (b'{"jsonrpc":"2.0","id":true,"method":"ping"}',),
            400,
            [43],
            400,
            [43],
            id="boolean-id",
        ),
        pytest.param(
            (),
            (b'{"jsonrpc":"2.0","id":9,"method":"tools/list","params":{"cursor":"more"}}',),
            400,
            [73],
            400,
            [73],
            id="cursor",
        ),
        pytest.param(
            (),
            (
                b'{"jsonrpc":"2.0","id":9,"method":"ping","params":{"_meta":{"identity":"example"}}}',
            ),
            400,
            [82],
            400,
            [82],
            id="protocol-metadata",
        ),
        pytest.param(
            (),
            (
                b'{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"summary","audience":"example"}}',
            ),
            400,
            [95],
            400,
            [95],
            id="caller-audience",
        ),
        pytest.param(
            (),
            (b'{"jsonrpc":"2.0","id":9,"method":"notifications/initialized"}',),
            400,
            [61],
            400,
            [61],
            id="request-id-on-notification",
        ),
    ],
)
async def test_personal_request_uses_the_same_bounded_envelope(
    headers, chunks, personal, personal_reads, ordinary, ordinary_reads
):
    personal_request, observed_personal = _request(chunks, raw_path=PATH.encode(), headers=headers)
    ordinary_request, observed_ordinary = _request(
        chunks,
        path=ORDINARY_PATH,
        raw_path=ORDINARY_PATH.encode(),
        headers=headers,
    )

    personal_reply = await personal_protocol.parse_personal_request(personal_request, path=PATH)
    ordinary_reply = await parse_door_request(ordinary_request, _registration(DECLARATION))
    for reply, expected in ((personal_reply, personal), (ordinary_reply, ordinary)):
        if isinstance(expected, str):
            assert reply == DoorRequest({"jsonrpc": "2.0", "id": 9, "method": "ping"}, expected)
        else:
            assert reply == BufferedDoorReply(expected)
    assert observed_personal == personal_reads
    assert observed_ordinary == ordinary_reads


@pytest.mark.parametrize(
    ("declaration", "result", "status", "agrees"),
    [
        pytest.param(
            DECLARATION,
            {"tools": [READ, WRITE, APPROVAL_WRITE]},
            200,
            True,
            id="complete-with-write",
        ),
        pytest.param(
            DECLARATION, {"tools": [READ, APPROVAL_WRITE]}, 200, False, id="missing-reviewed-write"
        ),
        pytest.param(READ_DECLARATION, {"tools": [READ, WRITE]}, 200, False, id="unreviewed-write"),
        pytest.param(
            DECLARATION,
            {"tools": [READ, WRITE, APPROVAL_WRITE, WRITE]},
            502,
            False,
            id="duplicate-name",
        ),
        pytest.param(
            DECLARATION,
            {"tools": [READ, WRITE, APPROVAL_WRITE], "nextCursor": "more"},
            502,
            False,
            id="partial-list",
        ),
        pytest.param(DECLARATION, {}, 502, False, id="missing-list"),
    ],
)
async def test_personal_catalogue_requires_the_reviewed_name_set(
    declaration, result, status, agrees
):
    reply = await _listing(declaration, result)

    assert reply.status == status
    assert personal_protocol.catalogue_agrees(declaration, reply.catalogue) is agrees
    if agrees:
        # A valid public list alone carries no evidence of the receiver's full catalogue.
        reply = replace(reply, catalogue=None)
    with pytest.raises(ValueError, match="^invalid receiver response$"):
        personal_protocol.public_personal_answer(
            DoorRequest(LIST, "2025-06-18"),
            reply,
            declaration=declaration,
            permitted_reads=("summary",),
        )


@pytest.mark.parametrize(
    ("kind", "cannot_undo", "annotation_fields", "agrees"),
    [
        pytest.param("read", (), {}, True, id="absent-annotations"),
        pytest.param("read", (), {"annotations": {}}, True, id="absent-hints"),
        pytest.param(
            "read",
            (),
            {"annotations": {"readOnlyHint": True, "destructiveHint": False}},
            True,
            id="consistent-read",
        ),
        pytest.param("read", (), {"annotations": {"readOnlyHint": False}}, False, id="non-read"),
        pytest.param(
            "read",
            (),
            {"annotations": {"readOnlyHint": True, "destructiveHint": True}},
            False,
            id="destructive-read",
        ),
        pytest.param("read", (), {"annotations": None}, UNREADABLE, id="null-annotations"),
        pytest.param("read", (), {"annotations": []}, UNREADABLE, id="array-annotations"),
        pytest.param(
            "read", (), {"annotations": {"readOnlyHint": None}}, UNREADABLE, id="null-hint"
        ),
        pytest.param(
            "read",
            (),
            {"annotations": {"readOnlyHint": True, "destructiveHint": 0}},
            UNREADABLE,
            id="numeric-hint",
        ),
        pytest.param(
            "read",
            (),
            {"annotations": {"readOnlyHint": "true", "destructiveHint": False}},
            UNREADABLE,
            id="string-hint",
        ),
        pytest.param("write", (), {}, True, id="missing-write-hints"),
        pytest.param(
            "write", (), {"annotations": {"readOnlyHint": True}}, False, id="write-as-read"
        ),
        pytest.param(
            "needs_a_person",
            (),
            {"annotations": {"readOnlyHint": True}},
            False,
            id="approval-write-as-read",
        ),
        pytest.param(
            "write",
            (),
            {"annotations": {"readOnlyHint": False, "destructiveHint": True}},
            False,
            id="destructive-outside-reviewed-subset",
        ),
        pytest.param(
            "needs_a_person",
            ("summary",),
            {"annotations": {"destructiveHint": False}},
            False,
            id="reversible-inside-reviewed-subset",
        ),
        pytest.param(
            "write",
            (),
            {"annotations": {"destructiveHint": False}},
            True,
            id="reviewed-reversible",
        ),
        pytest.param(
            "needs_a_person",
            ("summary",),
            {"annotations": {"destructiveHint": True}},
            True,
            id="reviewed-destructive",
        ),
        pytest.param("write", ("summary",), {"annotations": {}}, True, id="unreported-destructive"),
    ],
)
async def test_personal_catalogue_never_guesses_a_read(
    kind, cannot_undo, annotation_fields, agrees
):
    declaration = DoorSettings(tools=(("summary", kind),), cannot_undo=frozenset(cannot_undo))
    reply = await _listing(declaration, {"tools": [READ | annotation_fields]})

    assert reply.status == 200
    if agrees is UNREADABLE:
        assert reply.catalogue == UNREADABLE
    assert personal_protocol.catalogue_agrees(declaration, reply.catalogue) is (agrees is True)


async def test_personal_listing_contains_only_effective_reviewed_reads():
    declaration = DoorSettings(tools=(("first", "read"), ("summary", "read"), ("rewrite", "write")))
    schema = {"type": "object", "properties": {"count": {"type": "integer"}}}
    public_tool = {
        "name": "summary",
        "description": "Summary",
        "inputSchema": schema,
        "outputSchema": schema,
    }
    first = {"name": "first", "inputSchema": {"type": "object"}}
    reply = await _listing(
        declaration,
        {
            "tools": [
                public_tool | {"annotations": {"readOnlyHint": True}, "_meta": {"private": True}},
                first,
                WRITE,
            ]
        },
    )
    admitted = DoorRequest(LIST, "2025-06-18")

    assert personal_protocol.public_personal_answer(
        admitted,
        reply,
        declaration=declaration,
        permitted_reads=("summary",),
    ) == {
        "jsonrpc": "2.0",
        "id": 9,
        "result": {"tools": [public_tool]},
    }
    assert personal_protocol.public_personal_answer(
        admitted,
        reply,
        declaration=declaration,
        permitted_reads=("summary", "first"),
    ) == {
        "jsonrpc": "2.0",
        "id": 9,
        "result": {"tools": [first, public_tool]},
    }


@pytest.mark.parametrize(
    ("answer_fields", "expected"),
    [
        pytest.param(
            {
                "result": {
                    "content": [
                        {"type": "text", "text": "count: 7", "_meta": {"private": "private-block"}},
                        {"type": "image", "data": "AQ==", "mimeType": "image/png"},
                        {"type": "audio", "data": "Ag==", "mimeType": "audio/wav"},
                    ],
                    "structuredContent": {
                        "rows": [
                            {
                                "count": 7,
                                "_meta": "private-row",
                                "daimon/link": "private-link",
                                "Link": "kept",
                            }
                        ],
                        "daimon/audience": "private-audience",
                        "daimon/withheld": True,
                        "note": "The _meta example is business text.",
                    },
                    "_meta": {"daimon/withheld": True},
                    "authorization": "private-authorization",
                    "privateComparison": {"result": "private-comparison"},
                },
            },
            {
                "result": {
                    "content": [
                        {"type": "text", "text": "count: 7"},
                        {"type": "image", "data": "AQ==", "mimeType": "image/png"},
                        {"type": "audio", "data": "Ag==", "mimeType": "audio/wav"},
                    ],
                    "structuredContent": {
                        "rows": [{"count": 7, "Link": "kept"}],
                        "note": "The _meta example is business text.",
                    },
                },
            },
            id="public-content-and-business-data",
        ),
        pytest.param(
            {
                "result": {
                    "content": [
                        {
                            "type": "resource",
                            "resource": {
                                "uri": "https://private.example/resource",
                                "text": "private-resource",
                            },
                        }
                    ]
                }
            },
            None,
            id="embedded-resource",
        ),
        pytest.param(
            {
                "result": {
                    "content": [
                        {
                            "type": "resource_link",
                            "name": "example",
                            "uri": "https://private.example/link",
                        }
                    ]
                }
            },
            None,
            id="resource-link",
        ),
        pytest.param(
            {"result": {"isError": True, "content": [{"type": "text", "text": "private-error"}]}},
            None,
            id="unsuccessful-result",
        ),
        pytest.param(
            {"error": {"code": -32000, "message": "private-error", "data": {"private": True}}},
            None,
            id="receiver-error",
        ),
    ],
)
async def test_personal_projection_never_returns_private_receiver_material(answer_fields, expected):
    request, _ = _request((TOOL_CALL,), raw_path=PATH.encode())
    admitted = await personal_protocol.parse_personal_request(request, path=PATH)
    assert isinstance(admitted, DoorRequest)
    document = Document(
        "records",
        PersonalCaller(Person("00000000-0000-4000-8000-000000000001")),
        Read(),
        Placed("private", None, None, 7, private_coverage="checked"),
    )
    reply = await _exchange(
        DECLARATION,
        admitted,
        httpx.Response(
            200,
            json={"jsonrpc": "2.0", "id": 9} | answer_fields,
            headers={"x-example": "private-header"},
        ),
        document=document,
    )
    assert reply.status == 200 and reply.audience

    if expected is not None:
        public = personal_protocol.public_personal_answer(
            admitted,
            reply,
            declaration=DECLARATION,
            permitted_reads=("summary",),
        )
        assert public == {"jsonrpc": "2.0", "id": 9} | expected
        serialized = json.dumps(public)
        assert "private-" not in serialized
        assert json.dumps(reply.audience) not in serialized
    else:
        public = None
        failure = None
        try:
            public = personal_protocol.public_personal_answer(
                admitted,
                reply,
                declaration=DECLARATION,
                permitted_reads=("summary",),
            )
        except ValueError as error:
            failure = str(error)
        assert (failure, "private-error" in json.dumps(public)) == (
            "invalid receiver response",
            False,
        )


@pytest.mark.parametrize(
    "request_id", [0, "7", "項目", None], ids=["zero", "string", "unicode", "ack"]
)
async def test_personal_protocol_preserves_the_request_id_and_empty_ack(request_id):
    if request_id is None:
        body = ACK
        upstream = httpx.Response(204)
        expected = None
    else:
        body = json.dumps({"jsonrpc": "2.0", "id": request_id, "method": "ping"}).encode()
        upstream = httpx.Response(200, json={"jsonrpc": "2.0", "id": request_id, "result": {}})
        expected = {"jsonrpc": "2.0", "id": request_id, "result": {}}
    request, _ = _request((body,), raw_path=PATH.encode())

    admitted = await personal_protocol.parse_personal_request(request, path=PATH)
    assert isinstance(admitted, DoorRequest)
    reply = await _exchange(DECLARATION, admitted, upstream)
    public = personal_protocol.public_personal_answer(
        admitted,
        reply,
        declaration=DECLARATION,
        permitted_reads=(),
    )
    assert public == expected
    if public is not None:
        assert type(public["id"]) is type(request_id)
