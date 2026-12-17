"""`docs/examples/signed_server.py` and `docs/examples/fastmcp_server.py` against the examples
of the contract (CONTRACT section 9).

Every MCP request of the examples is replayed through the plain example's `respond` and through
the FastMCP example's real HTTP app, with the key, issuer, workspace and clock the file gives.
Each example is given the made-up server's names (`acme-records` and its two tools), as a company
sets its own. The checks themselves are `daimon_door`'s and are tested with it
(`packages/door/tests`); this file holds each example's wiring to them: a refused token is a 401
and no data, a refused call an error result and no data (CONTRACT section 4), a read answers
only from the Spaces the signed document opens, and a write runs exactly when the example says
it runs, once, on the signed arguments string, and answers with a receipt. Each example's own
tools, unchanged, are then called as Daimon signs a call for them: the read runs, and the write
runs only on its approval.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import importlib.util
import io
import json
import sys
import uuid
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from daimon_door import Door, MemorySpentIds, Refused, key_id, write_result
from fastmcp import FastMCP
from fastmcp.server.middleware import Middleware
from fastmcp.tools import Tool
from mcp.types import ToolAnnotations
from starlette.types import Message

ROOT = Path(__file__).parents[4]
EXAMPLES = ROOT / "docs" / "examples"
FOLDER = ROOT / "packages" / "testing" / "daimon" / "testing" / "door_fixtures"
REQUESTS = sorted(
    path for path in FOLDER.glob("*.json") if json.loads(path.read_text())["path"] == "/mcp"
)
assert REQUESTS, "the examples are where this test looks"
NOTES = [
    {"space": "alpha", "text": "Launch plan for Beta"},
    {"space": "beta", "text": "Beta only"},
    {"space": "gamma", "text": "Not opened to anyone here"},
]
"""One note per Space: the examples' documents open `alpha`, sometimes `beta`, never `gamma`."""
CHECK_FAILED = "Nothing was done: Daimon's signed call could not be checked."
NOT_APPROVED = "Nothing changed: this change was not approved as sent."

Answer = tuple[int, dict[str, Any] | None, list[dict[str, Any]]]
"""What a replay ends in: the HTTP status, the JSON-RPC answer, and what each write ran on."""


def _load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, EXAMPLES / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # as `python <file>` has it, so its types resolve
    spec.loader.exec_module(module)
    return module


def _clock(fixture: dict[str, Any]) -> Callable[[], float]:
    return lambda: float(fixture["verify_at"])


def _plain(fixture: dict[str, Any]) -> tuple[ModuleType, list[dict[str, Any]]]:
    """The plain example, set up as the examples' server: its name, workspace, tools and notes."""
    module = _load("signed_server")
    ran: list[dict[str, Any]] = []

    def write(document: object, arguments: dict[str, Any]) -> dict[str, Any]:
        ran.append(arguments)
        return write_result("Added record 7.")

    vars(module).update(
        NAME=fixture["server_name"],
        WORKSPACE=fixture["workspace"],
        TOOLS={
            "records_search": (module.search_notes, True, {}),
            "records_add": (write, False, {}),
        },
        NOTES=list(NOTES),
    )
    module.Handler.door = module.make_door(
        fixture["public_key_pem"],
        MemorySpentIds(_clock(fixture)),
        issuer=fixture["issuer"],
        clock=_clock(fixture),
    )
    return module, ran


def _send_plain(module: ModuleType, fixture: dict[str, Any]) -> tuple[int, dict[str, Any] | None]:
    authorization, body = f"Bearer {fixture['token']}", fixture["request_body"].encode()
    return asyncio.run(module.respond(module.Handler.door, authorization, body))


def _replay_plain(fixture: dict[str, Any], times: int) -> Answer:
    module, ran = _plain(fixture)
    for _ in range(times - 1):
        _send_plain(module, fixture)
    return (*_send_plain(module, fixture), ran)


def _replay_fastmcp(fixture: dict[str, Any], times: int) -> Answer:
    """The request through the FastMCP example's real HTTP app, with the examples' tools."""
    module = _load("fastmcp_server")
    vars(module)["NOTES"] = list(NOTES)
    ran: list[dict[str, Any]] = []

    def records_search(query: str) -> str:
        return module.search_notes()

    def records_add(table: str, values: list[dict[str, str]]) -> Any:
        ran.append({"table": table, "values": values})
        return module.receipt("Added record 7.")

    tools = [
        Tool.from_function(records_search, annotations=ToolAnnotations(readOnlyHint=True)),
        Tool.from_function(records_add, annotations=ToolAnnotations(readOnlyHint=False)),
    ]
    server = module.behind_the_door(
        fixture["server_name"],
        fixture["public_key_pem"],
        MemorySpentIds(_clock(fixture)),
        tools,
        workspace=fixture["workspace"],
        issuer=fixture["issuer"],
        clock=_clock(fixture),
    )
    request = (fixture["token"], fixture["request_body"])
    status, body = _post(server, [request] * times)[-1]
    return status, body, ran


def _post(server: FastMCP, requests: list[tuple[str, str]]) -> list[tuple[int, Any]]:
    """Each (token, body) posted in turn to the server's real HTTP app: status and answer. Of a
    tool's result only `content` and `isError` are kept: the contract reads text, and FastMCP adds
    structured content to a plain read. Any other result is kept whole."""
    app = server.http_app(path="/mcp", stateless_http=True, json_response=True)

    async def send() -> list[httpx.Response]:
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://tools"
            ) as client,
        ):
            return [
                await client.post(
                    "/mcp",
                    content=body,
                    headers={
                        "authorization": f"Bearer {token}",
                        "accept": "application/json, text/event-stream",
                        "content-type": "application/json",
                    },
                )
                for token, body in requests
            ]

    answers: list[tuple[int, Any]] = []
    for response in asyncio.run(send()):
        body = response.json() if response.status_code == 200 else None
        if body is not None and "content" in body.get("result", {}):
            body["result"] = {key: body["result"][key] for key in ("content", "isError")}
        answers.append((response.status_code, body))
    return answers


@pytest.mark.parametrize("replay", [_replay_plain, _replay_fastmcp], ids=["plain", "fastmcp"])
@pytest.mark.parametrize("path", REQUESTS, ids=lambda path: path.stem)
def test_every_example_request_gets_the_answer_the_contract_gives(
    path: Path, replay: Callable[[dict[str, Any], int], Answer]
) -> None:
    fixture = json.loads(path.read_text())
    expected = fixture["expected"]
    sent_twice = expected.get("sent_twice", False)
    status, body, ran = replay(fixture, 2 if sent_twice else 1)
    if expected["outcome"] == "refused":
        # `ran` records writes; the example sent twice is a read, so its first send adds none.
        assert ran == [], "a refused call runs nothing"
        if expected["stage"] == "door":
            assert status == 401, "a refused token is a 401 and no data"
            return
        text = NOT_APPROVED if expected["stage"] == "approval" else CHECK_FAILED
        assert status == 200 and body is not None
        assert body["result"] == {"content": [{"type": "text", "text": text}], "isError": True}
        return
    assert status == 200 and body is not None
    result = body["result"]
    if expected["tool"] == "records_search":
        text = result["content"][0]["text"]
        opened = set(expected["reading"].get("spaces", {}))
        assert ("Launch plan for Beta" in text) == ("alpha" in opened), (expected, text)
        assert ("Beta only" in text) == ("beta" in opened), (expected, text)
        assert "Not opened" not in text and result["isError"] is False
        return
    assert ran == [expected["arguments"]], "it ran once, on the signed string"
    assert result == {"content": [{"type": "text", "text": "Added record 7."}], "isError": False}


KEY = Ed25519PrivateKey.generate()
PUBLIC_KEY = KEY.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo).decode()
NOW = 1_800_000_000
OWN_NAME = "tools"
"""The name each example's own tools are served under here."""
OWN_WORKSPACE = "discord:1"


def _digest(text: str) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(text.encode()).digest()).decode().rstrip("=")


def _own_call(tool: str, arguments: dict[str, Any], *, approved: bool) -> tuple[str, str]:
    """A token and a `tools/call` body for one of an example's own tools, signed as Daimon signs
    one (CONTRACT sections 2 to 5) for a person in a room of the Space `support`: a card write
    approved for exactly these arguments, or a read."""
    text = json.dumps(arguments, separators=(",", ":"))
    operation: dict[str, str] = {"kind": "read"}
    if approved:
        op = _digest(f"{OWN_NAME}\n{tool}\n{text}")
        operation = {"kind": "card_write", "id": "p-1", "op": op}
    document = {
        "v": 2, "server": OWN_NAME, "operation": operation,
        "caller": {"kind": "live", "person": {"account": "00000000-0000-4000-8000-000000000001"}},
        "place": {"outcome": "placed", "kind": "space", "room": "room-1", "thread": None,
                  "spaces": [{"name": "support", "settings": {}}],
                  "history": {"rooms": [], "closed_threads": [], "open_threads": []}},
    }  # fmt: skip
    signed = json.dumps(document, sort_keys=True, separators=(",", ":"))
    claims = {
        "iss": "daimon", "aud": OWN_NAME, "iat": NOW, "exp": NOW + 120, "jti": uuid.uuid4().hex,
        "ws": OWN_WORKSPACE, "aud_sha": _digest(signed),
    }  # fmt: skip
    token = jwt.encode(claims, KEY, algorithm="EdDSA", headers={"kid": key_id(KEY.public_key())})
    meta = {"daimon/audience": signed, "daimon/arguments": text}
    params = {"name": tool, "arguments": arguments, "_meta": meta}
    return token, json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params})


OWN_CALLS = [
    ("search_notes", {}, False),
    ("add_note", {"space": "support", "text": "Call back on Monday."}, False),
    ("add_note", {"space": "support", "text": "Call back on Monday."}, True),
    ("add_note", {"space": "support"}, True),
]
"""A read, a write with no approval, the same write approved, and an approved write without
its text."""


def _plain_own(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """The plain example as it starts from its environment."""
    monkeypatch.setenv("SERVER_NAME", OWN_NAME)
    monkeypatch.setenv("SERVER_WORKSPACE", OWN_WORKSPACE)
    return _load("signed_server")


def _own_plain(monkeypatch: pytest.MonkeyPatch) -> tuple[list[dict[str, Any]], list[Any]]:
    module = _plain_own(monkeypatch)
    door = module.make_door(PUBLIC_KEY, MemorySpentIds(lambda: NOW), clock=lambda: NOW)
    answers = [
        asyncio.run(module.respond(door, f"Bearer {token}", body.encode()))[1]["result"]
        for token, body in (_own_call(*call[:2], approved=call[2]) for call in OWN_CALLS)
    ]
    return answers, module.NOTES


def _own_fastmcp(monkeypatch: pytest.MonkeyPatch) -> tuple[list[dict[str, Any]], list[Any]]:
    module = _load("fastmcp_server")
    server = module.behind_the_door(
        OWN_NAME,
        PUBLIC_KEY,
        MemorySpentIds(lambda: NOW),
        module.TOOLS,
        workspace=OWN_WORKSPACE,
        clock=lambda: NOW,
    )
    calls = [_own_call(*call[:2], approved=call[2]) for call in OWN_CALLS]
    return [body["result"] for _, body in _post(server, calls)], module.NOTES


@pytest.mark.parametrize("serve", [_own_plain, _own_fastmcp], ids=["plain", "fastmcp"])
def test_each_example_runs_its_own_read_and_its_own_write_only_on_its_approval(
    serve: Callable[[pytest.MonkeyPatch], tuple[list[dict[str, Any]], list[Any]]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The examples unchanged: `add_note` is a write because the example marks it as one, so it
    runs only on its approval, and only with its text."""
    (read, unapproved, approved, no_text), notes = serve(monkeypatch)
    assert read["isError"] is False, "the read runs"
    assert "Refunds over 100" in read["content"][0]["text"], "on the Space the document opens"
    assert unapproved == {"content": [{"type": "text", "text": NOT_APPROVED}], "isError": True}, (
        "the write with no approval does not run"
    )
    assert approved == {"content": [{"type": "text", "text": "Added note 3."}], "isError": False}, (
        "the approved write runs, and answers with a receipt"
    )
    assert no_text["isError"] is True, "a note without its text is refused"
    assert [note["text"] for note in notes][2:] == ["Call back on Monday."], "one note added"


LIFECYCLE = [
    ("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                    "clientInfo": {"name": "daimon", "version": "1"}}),
    ("tools/list", {}),
]  # fmt: skip
"""The requests before any tool call: neither carries a document, so neither token signs one."""


def _lifecycle_token(**document_hash: Any) -> str:
    claims = {
        "iss": "daimon", "aud": OWN_NAME, "iat": NOW, "exp": NOW + 120, "jti": uuid.uuid4().hex,
        "ws": OWN_WORKSPACE, **document_hash,
    }  # fmt: skip
    return jwt.encode(claims, KEY, algorithm="EdDSA", headers={"kid": key_id(KEY.public_key())})


def _lifecycle(tokens: list[str]) -> list[tuple[str, str]]:
    """Each token on the next lifecycle request in turn: `initialize`, then `tools/list`."""
    return [
        (token, json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}))
        for token, (method, params) in zip(tokens, LIFECYCLE * len(tokens), strict=False)
    ]


Requests = list[tuple[str, str]]


def _lifecycle_plain(monkeypatch: pytest.MonkeyPatch, requests: Requests) -> list[tuple[int, Any]]:
    module = _plain_own(monkeypatch)
    door = module.make_door(PUBLIC_KEY, MemorySpentIds(lambda: NOW), clock=lambda: NOW)
    return [
        asyncio.run(module.respond(door, f"Bearer {token}", body.encode()))
        for token, body in requests
    ]


def _lifecycle_fastmcp(
    monkeypatch: pytest.MonkeyPatch, requests: Requests
) -> list[tuple[int, Any]]:
    module = _load("fastmcp_server")
    server = module.behind_the_door(
        OWN_NAME, PUBLIC_KEY, MemorySpentIds(lambda: NOW), module.TOOLS,
        workspace=OWN_WORKSPACE, clock=lambda: NOW,
    )  # fmt: skip
    return _post(server, requests)


@pytest.mark.parametrize("serve", [_lifecycle_plain, _lifecycle_fastmcp], ids=["plain", "fastmcp"])
def test_each_example_answers_initialize_and_listing_only_on_a_token_without_a_document(
    serve: Callable[[pytest.MonkeyPatch, Requests], list[tuple[int, Any]]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CONTRACT section 2: `aud_sha` is a claim of a `tools/call` token only. Initialization and
    the tool list run on a token without one; a token that signs a document, or names a null
    one, is refused for them and lists nothing, before its id is spent: a call's token sent on
    `initialize` still runs its own call afterwards."""
    initialized, listed = serve(monkeypatch, _lifecycle([_lifecycle_token(), _lifecycle_token()]))
    assert initialized[0] == 200 and initialized[1]["result"]["serverInfo"]["name"] == OWN_NAME
    assert listed[0] == 200
    assert {tool["name"] for tool in listed[1]["result"]["tools"]} == {"search_notes", "add_note"}
    for document_hash in ({"aud_sha": _digest("{}")}, {"aud_sha": None}):
        tokens = [_lifecycle_token(**document_hash), _lifecycle_token(**document_hash)]
        answers = serve(monkeypatch, _lifecycle(tokens))
        assert [status for status, _ in answers] == [401, 401], document_hash
    token, call = _own_call("search_notes", {}, approved=False)
    (refused, _), (answered, body) = serve(monkeypatch, [*_lifecycle([token]), (token, call)])
    assert (refused, answered) == (401, 200), "refused on initialize, its id not spent"
    assert "Refunds over 100" in body["result"]["content"][0]["text"], "its own call runs"


def test_the_plain_example_answers_an_envelope_it_cannot_read_with_400(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The JSON-RPC envelope is not signed: one that is not JSON, or that Python's reader gives up
    on (`RecursionError`, at a depth that depends on the machine's stack, so forced here), names
    no method: it is a bad request on a token that signs no document, and a tool call's token is
    refused on it (401), as on any request that is not a tool call."""
    module = _plain_own(monkeypatch)
    door = module.make_door(PUBLIC_KEY, MemorySpentIds(lambda: NOW), clock=lambda: NOW)
    token, _ = _own_call("search_notes", {}, approved=False)
    assert asyncio.run(module.respond(door, f"Bearer {token}", b"{"))[0] == 401, "a call's token"
    status, _ = asyncio.run(module.respond(door, f"Bearer {_lifecycle_token()}", b"{"))
    assert status == 400, "not JSON"

    def gives_up(_: bytes) -> object:
        raise RecursionError("forced")

    monkeypatch.setattr(module, "json", SimpleNamespace(loads=gives_up))
    _, body = _own_call("search_notes", {}, approved=False)
    status, _ = asyncio.run(module.respond(door, f"Bearer {_lifecycle_token()}", body.encode()))
    assert status == 400, "the reader gave up"


DEEP = 100_000


@pytest.mark.parametrize(
    "body",
    [
        "[" * DEEP + "]" * DEEP,
        '{"a":' * DEEP + "1" + "}" * DEEP,
        '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"add_note","arguments":'
        + "[" * DEEP
        + "]" * DEEP
        + "}}",
    ],
    ids=["array", "object", "arguments"],
)
def test_the_plain_example_never_fails_or_writes_on_a_deeply_nested_envelope(
    body: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Whether Python reads JSON nested 100,000 deep depends on the machine's stack. Read or not,
    the answer is never a server error, and nothing is written without a verified call."""
    module = _plain_own(monkeypatch)
    door = module.make_door(PUBLIC_KEY, MemorySpentIds(lambda: NOW), clock=lambda: NOW)
    notes = list(module.NOTES)
    token, _ = _own_call("search_notes", {}, approved=False)
    status, _ = asyncio.run(module.respond(door, f"Bearer {token}", body.encode()))
    assert status < 500, "never a server error"
    assert notes == module.NOTES, "nothing written"


def test_the_plain_example_lists_each_tool_as_a_read_or_a_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _plain_own(monkeypatch)
    listed = {tool["name"]: tool for tool in module.tools()}
    assert {name: tool["annotations"] for name, tool in listed.items()} == {
        "search_notes": {"readOnlyHint": True},
        "add_note": {"readOnlyHint": False, "destructiveHint": False},
    }, "each tool says whether it only reads: Daimon sorts them by that"
    assert listed["add_note"]["inputSchema"]["required"] == ["space", "text"], "both arguments"
    door = module.make_door(PUBLIC_KEY, MemorySpentIds())
    assert (door.reads, door.writes) == ({"search_notes"}, {"add_note"}), "and its door agrees"


@pytest.mark.parametrize("unset", ["SERVER_NAME", "SERVER_WORKSPACE"])
def test_the_plain_example_will_not_start_without_its_name_and_workspace(
    unset: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _plain_own(monkeypatch)
    monkeypatch.delenv(unset)
    with pytest.raises(SystemExit, match=unset):
        _load("signed_server").main()


# --- the HTTP boundary of each example ---------------------------------------------------------


class Recorded(MemorySpentIds):
    """Spent ids in memory, with every id the door asked to spend."""

    def __init__(self) -> None:
        super().__init__(lambda: NOW)
        self.asked: list[str] = []

    async def spend(self, token_id: str, retain_until: int) -> bool:
        self.asked.append(token_id)
        return await super().spend(token_id, retain_until)


LIMIT = 1_000_000
"""The examples' upload limit, in bytes, inclusive."""
LISTING = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}).encode()


def _sized(size: int) -> bytes:
    """A `tools/list` request of exactly `size` bytes, padded with JSON whitespace."""
    return LISTING + b" " * (size - len(LISTING))


def _fastmcp_own(spent: Recorded) -> tuple[ModuleType, FastMCP]:
    module = _load("fastmcp_server")
    server = module.behind_the_door(
        OWN_NAME, PUBLIC_KEY, spent, module.TOOLS, workspace=OWN_WORKSPACE, clock=lambda: NOW
    )
    return module, server


def _http(token: str, *extra: tuple[bytes, bytes]) -> list[tuple[bytes, bytes]]:
    return [
        (b"host", b"tools"),
        (b"authorization", f"Bearer {token}".encode()),
        (b"accept", b"application/json, text/event-stream"),
        (b"content-type", b"application/json"),
        *extra,
    ]


def _drive(
    server: FastMCP, headers: list[tuple[bytes, bytes]], events: list[Message]
) -> tuple[list[Message], int]:
    """One request through the FastMCP example's real app, in process: the ASGI messages it
    sent, and how many times it asked to receive. `events` are given in turn; after them the
    client has gone (`http.disconnect`), so nothing waits."""
    app = server.http_app(path="/mcp", stateless_http=True, json_response=True)
    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "POST",
        "scheme": "http", "path": "/mcp", "raw_path": b"/mcp", "root_path": "",
        "query_string": b"", "headers": headers, "client": ("test", 1), "server": ("tools", 80),
    }  # fmt: skip
    sent: list[Message] = []
    asked = 0

    async def receive() -> Message:
        nonlocal asked
        asked += 1
        return events[asked - 1] if asked <= len(events) else {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        sent.append(message)

    async def run() -> None:
        async with app.router.lifespan_context(app):
            await app(scope, receive, send)

    asyncio.run(run())
    return sent, asked


def _chunks(body: bytes, parts: int) -> list[Message]:
    step = -(-len(body) // parts)
    pieces = [body[at : at + step] for at in range(0, len(body), step)]
    return [
        {"type": "http.request", "body": piece, "more_body": at < len(pieces) - 1}
        for at, piece in enumerate(pieces)
    ]


def _status(sent: list[Message]) -> int | None:
    return next((m["status"] for m in sent if m["type"] == "http.response.start"), None)


@pytest.mark.parametrize("parts", [1, 3])
@pytest.mark.parametrize(("size", "status"), [(LIMIT - 1, 200), (LIMIT, 200), (LIMIT + 1, 413)])
def test_fastmcp_bounds_the_body_before_authentication(size: int, status: int, parts: int) -> None:
    """At most 1,000,000 bytes are read before the token is checked, counted as they arrive in
    one chunk or several, with no length or a misleading one. One byte more is a 413: nothing
    is verified or spent, and nothing more is asked of the client."""
    events = _chunks(_sized(size), parts)
    if status == 413:  # the client has more to send after the chunk that goes over
        events[-1]["more_body"] = True
        events.append({"type": "http.request", "body": b" ", "more_body": False})
    for declared in ([], [(b"content-length", b"10")], [(b"content-length", b"999999999")]):
        spent = Recorded()
        _, server = _fastmcp_own(spent)
        sent, asked = _drive(server, _http(_lifecycle_token(), *declared), events)
        assert _status(sent) == status, (size, parts, declared)
        if status == 413:
            assert spent.asked == [], "nothing verified or spent"
            assert asked == parts, "no chunk asked for after the one that went over"
        else:
            assert len(spent.asked) == 1, "verified once"


def test_fastmcp_handles_a_disconnect_during_upload() -> None:
    """A client that leaves mid-upload ends the request quietly: no answer is attempted, no
    token is verified or spent and no tool runs."""
    token, call = _own_call("add_note", {"space": "support", "text": "x"}, approved=True)
    spent = Recorded()
    module, server = _fastmcp_own(spent)
    notes = list(module.NOTES)
    events = [_chunks(call.encode(), 2)[0], {"type": "http.disconnect"}]
    sent, _ = _drive(server, _http(token), events)
    assert (sent, spent.asked, module.NOTES) == ([], [], notes)


def test_fastmcp_replays_the_accepted_body_once_unchanged() -> None:
    """The framework receives exactly the accepted bytes, once, as one message, with the method
    they name set; anything it asks for after that comes from the client itself. Through the
    real app, a tool call sent in pieces runs."""
    module = _load("fastmcp_server")
    seen: list[Message] = []
    methods: list[str] = []

    async def framework(scope: Any, receive: Any, send: Any) -> None:
        methods.append(module.METHOD.get())
        seen.extend([await receive(), await receive()])

    later: Message = {"type": "http.disconnect"}
    events = [*_chunks(LISTING, 3), later]

    async def receive() -> Message:
        return events.pop(0)

    async def send(message: Message) -> None:
        raise AssertionError(message)

    asyncio.run(module.RequestMethod(framework)({"type": "http"}, receive, send))
    assert seen == [{"type": "http.request", "body": LISTING, "more_body": False}, later]
    assert methods == ["tools/list"]
    token, call = _own_call("search_notes", {}, approved=False)
    sent, _ = _drive(_fastmcp_own(Recorded())[1], _http(token), _chunks(call.encode(), 4))
    body = json.loads(
        b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
    )
    assert "Refunds over 100" in body["result"]["content"][0]["text"], "the call ran"


class Watch(Middleware):
    """Around every other tool middleware: the document left set once a call is over."""

    def __init__(self, module: ModuleType) -> None:
        self.module, self.after = module, []

    async def on_call_tool(self, context: Any, call_next: Any) -> Any:
        try:
            return await call_next(context)
        finally:
            self.after.append(self.module.DOCUMENT.get(None))


def test_fastmcp_clears_request_state_after_success_and_failure() -> None:
    """The method and the checked document belong to one request: both are unset when it ends,
    whether the tool answered or failed, and when the framework itself failed."""
    module = _load("fastmcp_server")

    def broken() -> str:
        """Fails."""
        raise RuntimeError("the tool failed")

    tools = [
        *module.TOOLS,
        Tool.from_function(broken, annotations=ToolAnnotations(readOnlyHint=True)),
    ]
    server = module.behind_the_door(
        OWN_NAME, PUBLIC_KEY, Recorded(), tools, workspace=OWN_WORKSPACE, clock=lambda: NOW
    )
    watch = Watch(module)
    server.middleware.insert(0, watch)
    for tool in ("search_notes", "broken"):
        token, call = _own_call(tool, {}, approved=False)
        _drive(server, _http(token), _chunks(call.encode(), 1))
    assert watch.after == [None, None], "no document left after a call, answered or failed"

    async def failing(scope: Any, receive: Any, send: Any) -> None:
        raise RuntimeError("the framework failed")

    async def after_failure() -> str:
        events = _chunks(LISTING, 1)
        with pytest.raises(RuntimeError):
            await module.RequestMethod(failing)({"type": "http"}, lambda: _pop(events), None)
        return module.METHOD.get()

    assert asyncio.run(after_failure()) == "", "the method unset after a failure"
    sent: list[Message] = []

    async def after_success() -> str:
        events = _chunks(LISTING, 1)

        async def answered(scope: Any, receive: Any, send: Any) -> None:
            await receive()

        await module.RequestMethod(answered)({"type": "http"}, lambda: _pop(events), sent.append)
        return module.METHOD.get()

    assert asyncio.run(after_success()) == "", "and after success"


async def _pop(events: list[Message]) -> Message:
    return events.pop(0)


def _handle(module: ModuleType, raw: bytes, *, reset: bool = False) -> tuple[bytes, list[int]]:
    """`raw` sent to the plain example's own `Handler`, in process: what it wrote back, and the
    size of every body read it made. `reset`: the connection breaks on the first body read."""
    reads: list[int] = []

    class Reads(io.BytesIO):
        def read(self, size: int | None = -1) -> bytes:
            reads.append(-1 if size is None else size)
            if reset:
                raise ConnectionResetError
            return super().read(size)

    class Handler(module.Handler):
        def setup(self) -> None:
            self.rfile, self.wfile = Reads(raw), io.BytesIO()

        def finish(self) -> None:
            pass

        def log_message(self, *_: object) -> None:
            pass

    handler = Handler(None, ("test", 1), None)
    return handler.wfile.getvalue(), reads


def _request(body: bytes, *headers: str, token: str | None = None) -> bytes:
    lines = ["POST /mcp HTTP/1.1", "Host: tools"]
    lines += [f"Authorization: Bearer {token or _lifecycle_token()}", *headers]
    return ("\r\n".join(lines) + "\r\n\r\n").encode() + body


def test_the_plain_handler_bounds_and_completes_the_upload_before_authentication(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The plain example reads one bounded `Content-Length` of body, whole, before it checks
    the token. It answers 413 for more than 1,000,000 bytes and 400 for framing it does not
    read (a transfer coding, several or malformed lengths), each without reading the body; and it stops without an answer when the body ends early or
    the connection breaks. None of these verifies or spends a token."""
    module = _plain_own(monkeypatch)

    def sent(raw: bytes, *, reset: bool = False) -> tuple[int | None, list[int], list[str]]:
        spent = Recorded()
        module.Handler.door = module.make_door(PUBLIC_KEY, spent, clock=lambda: NOW)
        out, reads = _handle(module, raw, reset=reset)
        return (int(out.split(b" ", 2)[1]) if out else None), reads, spent.asked

    for size, status in ((LIMIT - 1, 200), (LIMIT, 200)):
        answered, reads, spent = sent(_request(_sized(size), f"Content-Length: {size}"))
        assert (answered, reads, len(spent)) == (status, [size], 1), size
    for length in (str(LIMIT + 1), "9" * 5000, "0" * 5000 + str(LIMIT + 1)):
        assert sent(_request(b"", f"Content-Length: {length}")) == (413, [], []), length[:9]
    for headers in (
        ["Content-Length: abc"],
        ["Content-Length: -1"],
        ["Content-Length: \u00b2"],
        ["Content-Length: 1e3"],
        ["Content-Length: 4, 4"],
        ["Content-Length: 4", "Content-Length: 4"],
        ["Transfer-Encoding: chunked"],
        ["Content-Length: 4", "Transfer-Encoding: chunked"],
    ):
        assert sent(_request(b"null", *headers)) == (400, [], []), headers
    assert sent(_request(LISTING[:10], f"Content-Length: {len(LISTING)}"))[::2] == (None, [])
    assert sent(_request(LISTING, f"Content-Length: {len(LISTING)}"), reset=True)[::2] == (None, [])
    status, _, spent = sent(_request(b""))
    assert (status, len(spent)) == (400, 1), "no length is an empty body, then checked"


def _plain_answer(module: ModuleType, door: Door) -> Callable[[str, str], int]:
    return lambda token, body: asyncio.run(module.respond(door, f"Bearer {token}", body.encode()))[
        0
    ]


def _fastmcp_answer(server: FastMCP) -> Callable[[str, str], int]:
    return lambda token, body: _post(server, [(token, body)])[0][0]


def _both(monkeypatch: pytest.MonkeyPatch, spent: Recorded) -> list[Callable[[str, str], int]]:
    """Each example on one store, as a function from (token, body) to the HTTP status."""
    plain = _plain_own(monkeypatch)
    _, server = _fastmcp_own(spent)
    return [
        _plain_answer(plain, plain.make_door(PUBLIC_KEY, spent, clock=lambda: NOW)),
        _fastmcp_answer(server),
    ]


def test_both_examples_check_the_actual_method_before_spending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tool call's token is checked against the method the body actually names, exactly as
    written: on any other method, an unreadable body or a batch it is refused (401) before its
    id is spent, so its own tool call then runs, once."""
    for answer in _both(monkeypatch, spent := Recorded()):
        token, call = _own_call("search_notes", {}, approved=False)
        message = json.loads(call)
        for method in ("tools/list", "Tools/call", "tools/call ", "initialize"):
            assert answer(token, json.dumps({**message, "method": method})) == 401, method
        no_method = {key: value for key, value in message.items() if key != "method"}
        for body in (json.dumps(no_method), json.dumps([message]), "{", ""):
            assert answer(token, body) == 401, body[:20]
        assert spent.asked == [], "nothing spent"
        assert answer(token, call) == 200, "its own call runs"
        assert answer(token, call) == 401, "once"
        spent.asked.clear()


def test_both_examples_refuse_an_explicit_null_meta_as_bad_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tool call whose `_meta` is null is refused by `Door.call` as `bad_call`, in both
    examples, before any tool runs: FastMCP reads a null `_meta` as none, so the FastMCP example
    keeps what the request sent."""
    codes: list[str] = []
    check = Door.call

    def recorded(door: Door, identity: Any, params: Any) -> Any:
        try:
            return check(door, identity, params)
        except Refused as refused:
            codes.append(refused.code)
            raise

    monkeypatch.setattr(Door, "call", recorded)
    for answer in _both(monkeypatch, Recorded()):
        token, call = _own_call("add_note", {"space": "support", "text": "x"}, approved=True)
        message = json.loads(call)
        message["params"]["_meta"] = None
        assert answer(token, json.dumps(message)) == 200, "an error result"
    assert codes == ["bad_call", "bad_call"]
