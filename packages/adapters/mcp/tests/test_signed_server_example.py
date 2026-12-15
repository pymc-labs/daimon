"""`docs/examples/signed_server.py` and `docs/examples/fastmcp_server.py` against the recorded
examples of the contract (CONTRACT section 11).

Every MCP request the contract records is replayed through the plain example's `respond` and
through the FastMCP example's real HTTP app, with the key, issuer and clock the file gives. Each
example is given the made-up server's names (`acme-records` and its three tools), as a company
sets its own. The checks themselves are `daimon_door`'s and are tested with it
(`packages/door/tests`); this file holds each example's wiring to them: a refused token is a 401
and no data, a refused document an error result and no data (CONTRACT section 4), a read answers
only from the Spaces the signed document opens, and a write runs exactly when the recorded
example accepts it, once, on the signed arguments string, and answers with a receipt.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import io
import json
import sys
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any

import httpx
import pytest
from daimon_door import MemorySpentIds, write_result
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
    app = server.http_app(path="/mcp", stateless_http=True, json_response=True)
    headers = {
        "authorization": f"Bearer {fixture['token']}",
        "accept": "application/json, text/event-stream",
        "content-type": "application/json",
    }

    async def send() -> httpx.Response:
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://tools"
            ) as client,
        ):
            for _ in range(times - 1):
                await client.post("/mcp", content=fixture["request_body"], headers=headers)
            return await client.post("/mcp", content=fixture["request_body"], headers=headers)

    response = asyncio.run(send())
    body = response.json() if response.status_code == 200 else None
    if body is not None:  # FastMCP adds structured content to a plain read; the contract reads text
        body["result"] = {key: body["result"][key] for key in ("content", "isError")}
    return response.status_code, body, ran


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


def test_the_plain_example_says_what_each_tool_does_and_asks_daimon_for_nothing_else() -> None:
    module, _ = _plain(json.loads((FOLDER / "room-search.json").read_text()))
    hints = {tool["name"]: tool["annotations"] for tool in module.tools()}
    assert hints == {
        "records_search": {"readOnlyHint": True},
        "records_add": {"readOnlyHint": False, "destructiveHint": False},
        "records_publish": {"readOnlyHint": False, "destructiveHint": False},
    }
    printed = io.StringIO()
    with contextlib.redirect_stdout(printed):
        module.request(["--url", "https://records.example/mcp", "--workspace", "discord:1"])
    assert json.loads(printed.getvalue()) == {
        "name": "acme-records",
        "url": "https://records.example/mcp",
        "workspaces": ["discord:1"],
    }, "what a person types: no tools block, no checksum"


def test_the_fastmcp_example_reads_its_writes_from_read_only_hint() -> None:
    module = _load("fastmcp_server")
    assert {tool.name: tool.annotations.readOnlyHint for tool in module.TOOLS} == {
        "search_notes": True,
        "add_note": False,
    }
    keys = json.loads((FOLDER / "room-search.json").read_text())["public_key_pem"]
    server = module.behind_the_door("tools", keys, MemorySpentIds(), module.TOOLS)
    assert server.auth.door.writes == {"add_note"}


def test_the_plain_example_will_not_start_without_the_one_name_the_entry_carries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("sys.argv", ["signed_server.py", "request"])
    module, _ = _plain(json.loads((FOLDER / "room-search.json").read_text()))
    vars(module)["NAME"] = ""
    with pytest.raises(SystemExit, match="SERVER_NAME"):
        module.main()
