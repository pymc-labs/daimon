"""`docs/examples/signed_server.py` and `docs/examples/fastmcp_server.py` against the recorded
examples of the contract (CONTRACT section 11).

Every MCP request the contract records is replayed through the plain example's `respond` and
through the FastMCP example's real HTTP app, with the key, issuer and clock the file gives. Each
example is given the made-up server's names (`acme-records` and its three tools), as a company
sets its own. The checks themselves are `daimon_door`'s and are tested with it
(`packages/door/tests`); this file holds each example's wiring to them: a refused token is a 401
and no data, a refused document an error result and no data (CONTRACT section 4), a read answers
only from the Spaces the signed document opens, and a write runs exactly when the recorded
example accepts it, once, on the signed arguments string, and answers with a receipt. Each
example's own tools, unchanged, are then called as Daimon signs a call for them: the read runs,
and the write runs only on its approval.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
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
from daimon_door import MemorySpentIds, key_id, write_result
from fastmcp import FastMCP
from fastmcp.tools import Tool
from mcp.types import ToolAnnotations

ROOT = Path(__file__).parents[4]
EXAMPLES = ROOT / "docs" / "examples"
FOLDER = ROOT / "packages" / "testing" / "daimon" / "testing" / "door_fixtures"
REQUESTS = sorted(
    path for path in FOLDER.glob("*.json") if json.loads(path.read_text())["path"] == "/mcp"
)
NOTES = [
    {"space": "alpha", "text": "Launch plan for Beta"},
    {"space": "beta", "text": "Beta only"},
    {"space": "gamma", "text": "Not opened to anyone here"},
]
"""One note per Space: the recorded documents open `alpha`, sometimes `beta`, never `gamma`."""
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
    """The plain example, set up as the recorded server: its name, tools and notes."""
    module = _load("signed_server")
    ran: list[dict[str, Any]] = []

    def write(audience: object, arguments: dict[str, Any]) -> dict[str, Any]:
        ran.append(arguments)
        return write_result("Added record 7.")

    vars(module).update(
        NAME=fixture["server_name"],
        TOOLS={
            "records_search": (module.search_notes, True, {}),
            "records_add": (write, False, {}),
            "records_publish": (write, False, {}),
        },
        NEEDS_A_PERSON={"records_publish"},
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
    """The request through the FastMCP example's real HTTP app, with the recorded server's tools."""
    module = _load("fastmcp_server")
    vars(module)["NOTES"] = list(NOTES)
    ran: list[dict[str, Any]] = []

    def records_search(query: str, limit: int) -> str:
        return module.search_notes()

    def records_add(table: str, values: list[dict[str, str]]) -> Any:
        ran.append({"table": table, "values": values})
        return module.receipt("Added record 7.")

    def records_publish(table: str, post: str) -> Any:
        ran.append({"table": table, "post": post})
        return module.receipt("Added record 7.")

    reads, writes = ToolAnnotations(readOnlyHint=True), ToolAnnotations(readOnlyHint=False)
    tools = [
        Tool.from_function(records_search, annotations=reads),
        *(Tool.from_function(f, annotations=writes) for f in (records_add, records_publish)),
    ]
    server = module.behind_the_door(
        fixture["server_name"],
        fixture["public_key_pem"],
        MemorySpentIds(_clock(fixture)),
        tools,
        needs_a_person={"records_publish"},
        issuer=fixture["issuer"],
        clock=_clock(fixture),
    )
    request = (fixture["token"], fixture["request_body"])
    status, body = _post(server, [request] * times)[-1]
    return status, body, ran


def _post(server: FastMCP, requests: list[tuple[str, str]]) -> list[tuple[int, Any]]:
    """Each (token, body) posted in turn to the server's real HTTP app: status and answer. Of a
    tool's result only `content` and `isError` are kept: the contract reads text, and FastMCP adds
    structured content to a plain read."""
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
        if body is not None and "result" in body:
            body["result"] = {key: body["result"][key] for key in ("content", "isError")}
        answers.append((response.status_code, body))
    return answers


@pytest.mark.parametrize("replay", [_replay_plain, _replay_fastmcp], ids=["plain", "fastmcp"])
@pytest.mark.parametrize("path", REQUESTS, ids=lambda path: path.stem)
def test_every_recorded_request_gets_the_answer_the_contract_gives(
    path: Path, replay: Callable[[dict[str, Any], int], Answer]
) -> None:
    fixture = json.loads(path.read_text())
    expected = fixture["expected"]
    status, body, ran = replay(fixture, 2 if expected.get("sent_twice") else 1)
    if expected["outcome"] == "refused" and expected["stage"] == "door":
        assert status == 401, "a refused token is a 401 and no data"
        assert ran == []
        return
    assert status == 200 and body is not None
    result = body["result"]
    if expected["outcome"] == "refused":
        assert ran == [], "a refused document runs nothing"
        assert result == {"content": [{"type": "text", "text": CHECK_FAILED}], "isError": True}
        return
    tool = json.loads(fixture["request_body"])["params"]["name"]
    if tool == "records_search":
        text = result["content"][0]["text"]
        opened = set(expected["spaces"]) if expected["place"] != "unknown" else set()
        assert ("Launch plan for Beta" in text) == ("alpha" in opened), (expected, text)
        assert ("Beta only" in text) == ("beta" in opened), (expected, text)
        assert "Not opened" not in text and result["isError"] is False
    elif expected["outcome"] == "accepted" and not expected.get("write_refused"):
        params = json.loads(fixture["request_body"])["params"]
        signed = json.loads(params["_meta"]["daimon/arguments"])
        assert ran == [signed], "it ran once, on the signed string, not on params.arguments"
        assert result == {
            "content": [{"type": "text", "text": "Added record 7."}],
            "isError": False,
        }
    else:
        assert ran == [], "a refused write runs nothing"
        assert result == {"content": [{"type": "text", "text": NOT_APPROVED}], "isError": True}


KEY = Ed25519PrivateKey.generate()
PUBLIC_KEY = KEY.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo).decode()
NOW = 1_800_000_000
OWN_NAME = "tools"
"""The name each example's own tools are served under here."""


def _digest(text: str) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(text.encode()).digest()).decode().rstrip("=")


def _own_call(tool: str, arguments: dict[str, Any], *, approved: bool) -> tuple[str, str]:
    """A token and a `tools/call` body for one of an example's own tools, signed as Daimon signs
    one (CONTRACT sections 2 to 5) for a person in the Space `support`: approved on a card for
    exactly these arguments, or with proof `none`."""
    text = json.dumps(arguments, separators=(",", ":"))
    proof: dict[str, str] = {"kind": "none"}
    if approved:
        proof = {"kind": "card", "id": "p-1", "op": _digest(f"{OWN_NAME}\n{tool}\n{text}")}
    document = {
        "v": 1, "server": OWN_NAME, "place": "space", "entry": "turn", "attended": True,
        "person": {"sub": "chat:1"}, "spaces": [{"name": "support", "standing": "member",
        "settings": {}}], "chat_rooms": [], "readers": [], "closed_threads": [],
        "open_threads": None, "unlisted_threads": "open", "room": "room-1", "thread": None,
        "policy_rev": 1, "facts_generation": 1, "proof": proof, "reason": "room",
    }  # fmt: skip
    signed = json.dumps(document, sort_keys=True, separators=(",", ":"))
    claims = {
        "iss": "daimon", "aud": OWN_NAME, "iat": NOW, "exp": NOW + 120, "jti": uuid.uuid4().hex,
        "sub": "chat:1", "aud_sha": _digest(signed), "spaces": ["support"], "policy_rev": 1,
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


def _own_plain(monkeypatch: pytest.MonkeyPatch) -> tuple[list[dict[str, Any]], list[Any]]:
    monkeypatch.setenv("SERVER_NAME", OWN_NAME)
    module = _load("signed_server")
    door = module.make_door(PUBLIC_KEY, MemorySpentIds(lambda: NOW), clock=lambda: NOW)
    answers = [
        asyncio.run(module.respond(door, f"Bearer {token}", body.encode()))[1]["result"]
        for token, body in (_own_call(*call[:2], approved=call[2]) for call in OWN_CALLS)
    ]
    return answers, module.NOTES


def _own_fastmcp(monkeypatch: pytest.MonkeyPatch) -> tuple[list[dict[str, Any]], list[Any]]:
    module = _load("fastmcp_server")
    server = module.behind_the_door(
        OWN_NAME, PUBLIC_KEY, MemorySpentIds(lambda: NOW), module.TOOLS, clock=lambda: NOW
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
    assert read["isError"] is False, "the read runs with proof none"
    assert "Refunds over 100" in read["content"][0]["text"], "on the Space the document opens"
    assert unapproved == {"content": [{"type": "text", "text": NOT_APPROVED}], "isError": True}, (
        "the write with no approval does not run"
    )
    assert approved == {"content": [{"type": "text", "text": "Added note 3."}], "isError": False}, (
        "the approved write runs, and answers with a receipt"
    )
    assert no_text["isError"] is True, "a note without its text is refused"
    assert [note["text"] for note in notes][2:] == ["Call back on Monday."], "one note added"


def test_the_plain_example_answers_an_envelope_it_cannot_read_with_400(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The JSON-RPC envelope is not signed: one that is not JSON, or that Python's reader gives up
    on (`RecursionError`, at a depth that depends on the machine's stack, so forced here), is a
    bad request, whoever holds the token."""
    monkeypatch.setenv("SERVER_NAME", OWN_NAME)
    module = _load("signed_server")
    door = module.make_door(PUBLIC_KEY, MemorySpentIds(lambda: NOW), clock=lambda: NOW)
    token, _ = _own_call("search_notes", {}, approved=False)
    assert asyncio.run(module.respond(door, f"Bearer {token}", b"{"))[0] == 400, "not JSON"

    def gives_up(_: bytes) -> object:
        raise RecursionError("forced")

    monkeypatch.setattr(module, "json", SimpleNamespace(loads=gives_up))
    token, body = _own_call("search_notes", {}, approved=False)
    status, _ = asyncio.run(module.respond(door, f"Bearer {token}", body.encode()))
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
    monkeypatch.setenv("SERVER_NAME", OWN_NAME)
    module = _load("signed_server")
    door = module.make_door(PUBLIC_KEY, MemorySpentIds(lambda: NOW), clock=lambda: NOW)
    notes = list(module.NOTES)
    token, _ = _own_call("search_notes", {}, approved=False)
    status, _ = asyncio.run(module.respond(door, f"Bearer {token}", body.encode()))
    assert status < 500, "never a server error"
    assert notes == module.NOTES, "nothing written"


def test_the_plain_example_lists_its_tools_and_asks_daimon_for_nothing_else(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SERVER_NAME", "acme-records")
    module = _load("signed_server")
    listed = {tool["name"]: tool for tool in module.tools()}
    assert {name: tool["annotations"] for name, tool in listed.items()} == {
        "search_notes": {"readOnlyHint": True},
        "add_note": {"readOnlyHint": False, "destructiveHint": False},
    }, "each tool says whether it only reads: Daimon sorts them by that"
    assert listed["add_note"]["inputSchema"]["required"] == ["space", "text"], "both arguments"
    printed = io.StringIO()
    with contextlib.redirect_stdout(printed):
        module.request(["--url", "https://records.example/mcp", "--workspace", "discord:1"])
    assert json.loads(printed.getvalue()) == {
        "name": "acme-records",
        "url": "https://records.example/mcp",
        "workspaces": ["discord:1"],
    }, "what a person types: no tools block, no checksum"


def test_the_plain_example_will_not_start_without_the_one_name_the_entry_carries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SERVER_NAME", raising=False)
    monkeypatch.setattr("sys.argv", ["signed_server.py", "request"])
    with pytest.raises(SystemExit, match="SERVER_NAME"):
        _load("signed_server").main()
