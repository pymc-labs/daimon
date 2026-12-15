"""A small demo MCP server behind Daimon's door, on the standard library and `daimon-door` only.

Install:  pip install "daimon-door @ git+https://github.com/pymc-labs/daimon@<commit>#subdirectory=packages/door"
Name:     export SERVER_NAME=tools      # the one name; `request` and `serve` both read it
Run:      SIGNED_SERVER_PUBLIC_KEY='<the public key Daimon gave you>' python signed_server.py serve
Request:  python signed_server.py request --url https://tools.example.com/mcp
          (add --workspace discord:<guild id> to name the workspace, and --coding-tools to let
          people's own coding tools use the server)

`daimon_door` makes every check of Daimon's contract: the signed token on every request
(`Door.token`), and on every tool call the audience document and, for a write, its approval
(`Door.call`), after which a write runs on exactly the arguments that were approved. What is left
here is the server's own: its tools, whether each only reads (`readOnlyHint`, which Daimon sorts
them by), which writes need a person, and which notes a Space opens. `request` prints what
Daimon's operator gives `daimon mcp identity-entry`.

It is a demo. `serve` listens on HOST and PORT (default 127.0.0.1:8080) over plain HTTP: a real
server is reached over HTTPS. It keeps spent token ids in memory: a real server keeps them in one
table every process shares (`daimon_door.SpentIds`). Replace NOTES and the two tools with your
own data and tools.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, HTTPServer

from daimon_door import (
    Audience,
    Door,
    Identity,
    JsonValue,
    MemorySpentIds,
    Refused,
    SpentIds,
    write_result,
)

NAME = os.environ.get("SERVER_NAME", "")
MAX_BODY = 1_000_000
"""The largest request body read, in bytes: a demo's guard against a body without end."""
NOT_OPEN = "Nothing changed: that Space is not open to you here."
NOTES = [
    {"space": "support", "text": "Refunds over 100 need a second person."},
    {"space": "sales", "text": "Renewal call with the Acme team on Friday."},
]

Result = dict[str, JsonValue]
Tool = Callable[[Audience, dict[str, JsonValue]], Result]


def answer(text: str, *, failed: bool = False) -> Result:
    return {"content": [{"type": "text", "text": text}], "isError": failed}


def search_notes(audience: Audience, arguments: dict[str, JsonValue]) -> Result:
    """Search the notes your Spaces open to you."""
    # Your own rule: a note opens with its Space.
    opened = {space.name for space in audience.open_spaces}
    found = [note["text"] for note in NOTES if note["space"] in opened]
    return answer("\n".join(found) or "Nothing in the Spaces open to you here.")


def add_note(audience: Audience, arguments: dict[str, JsonValue]) -> Result:
    """Add a note to one of your Spaces: its name and the text."""
    space, text = arguments.get("space"), arguments.get("text")
    if not isinstance(space, str) or space not in {s.name for s in audience.open_spaces}:
        return write_result(NOT_OPEN, outcome="failed")
    if not isinstance(text, str):
        return write_result("Nothing changed: a note needs its text.", outcome="failed")
    NOTES.append({"space": space, "text": text})
    # A receipt, never data. When a write's outcome cannot be known (a service's answer was
    # lost), answer write_result(..., outcome="unconfirmed").
    return write_result(f"Added note {len(NOTES)}.")


TOOLS: dict[str, tuple[Tool, bool, dict[str, JsonValue]]] = {
    # name: (what it runs, whether it only reads, the JSON Schema of its arguments)
    "search_notes": (search_notes, True, {"type": "object", "properties": {}}),
    "add_note": (
        add_note,
        False,
        {
            "type": "object",
            "properties": {"space": {"type": "string"}, "text": {"type": "string"}},
            "required": ["space", "text"],
        },
    ),
}
NEEDS_A_PERSON: set[str] = set()  # writes that run only on a person's press of a card


def make_door(
    keys: str, spent: SpentIds, *, issuer: str = "daimon", clock: Callable[[], float] = time.time
) -> Door:
    """This server's door: its one name, Daimon's public keys, and which of its tools write."""
    writes = {name for name, (_, read_only, _) in TOOLS.items() if not read_only}
    return Door(
        NAME,
        keys,
        spent=spent,
        writes=writes,
        needs_a_person=NEEDS_A_PERSON,
        issuer=issuer,
        clock=clock,
    )


def tools() -> list[JsonValue]:
    """Each tool says whether it only reads (`readOnlyHint`): Daimon classifies it from that."""
    return [
        {
            "name": name,
            "description": run.__doc__,
            "annotations": {"readOnlyHint": True}
            if read_only
            else {"readOnlyHint": False, "destructiveHint": False},
            "inputSchema": schema,
        }
        for name, (run, read_only, schema) in TOOLS.items()
    ]


def call(door: Door, identity: Identity, params: dict[str, JsonValue]) -> Result:
    """A tool call: the signed document, and a write's approval, before anything runs."""
    try:
        checked = door.call(identity, params)
    except Refused as refused:  # an error result; the tool does not run
        if refused.stage == "approval":
            return answer("Nothing changed: this change was not approved as sent.", failed=True)
        return answer("Nothing was done: Daimon's signed call could not be checked.", failed=True)
    if checked.tool not in TOOLS:
        return answer("Unknown tool.", failed=True)
    run, _, _ = TOOLS[checked.tool]
    return run(checked.audience, checked.arguments)


async def respond(door: Door, authorization: str, body: bytes) -> tuple[int, Result | None]:
    """One request to the server: its HTTP status and answer."""
    try:
        identity = await door.token(authorization)  # every request, not only tool calls
    except Refused:
        return 401, {"error": "The signed identity was not accepted."}
    try:
        message: JsonValue = json.loads(body)
    except (ValueError, RecursionError):  # not JSON, or deeper than this machine's reader goes
        message = None
    if not isinstance(message, dict) or not isinstance(params := message.get("params", {}), dict):
        return 400, {"error": "The request is not JSON-RPC."}
    method, request_id = message.get("method"), message.get("id")
    result: Result
    if method == "tools/call":
        result = call(door, identity, params)
    elif method == "tools/list":
        result = {"tools": tools()}
    elif method == "initialize":
        result = {
            "protocolVersion": params.get("protocolVersion", "2025-03-26"),
            "capabilities": {"tools": {}},
            "serverInfo": {"name": NAME, "version": "1"},
        }
    elif request_id is None:
        return 202, None  # a notification
    else:
        error: Result = {"code": -32601, "message": "Unknown method."}
        return 200, {"jsonrpc": "2.0", "id": request_id, "error": error}
    return 200, {"jsonrpc": "2.0", "id": request_id, "result": result}


class Handler(BaseHTTPRequestHandler):
    door: Door

    def do_POST(self) -> None:
        length = self.headers.get("Content-Length", "0")
        if not length.isdigit() or int(length) > MAX_BODY:
            status, reply = 413, {"error": f"A request body is at most {MAX_BODY} bytes."}
        else:
            body = self.rfile.read(int(length))
            authorization = self.headers.get("Authorization", "")
            status, reply = asyncio.run(respond(self.door, authorization, body))
        raw = json.dumps(reply or {}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def request(argv: list[str]) -> None:
    """What Daimon's operator types: the name and the address. Daimon reads the tools itself."""
    given = dict(zip(argv, argv[1:], strict=False))
    entry: Result = {"name": NAME, "url": given.get("--url", "https://tools.example.com/mcp")}
    if "--workspace" in given:
        entry["workspaces"] = [given["--workspace"]]
    if "--coding-tools" in argv:
        entry["personal_claims"] = True
    print(json.dumps(entry, indent=2))


def main() -> None:
    if not NAME:
        sys.exit("Set SERVER_NAME to the name this server is registered under in Daimon.")
    if sys.argv[1:2] == ["request"]:
        return request(sys.argv[2:])
    Handler.door = make_door(os.environ["SIGNED_SERVER_PUBLIC_KEY"], MemorySpentIds())
    host, port = os.environ.get("HOST", "127.0.0.1"), int(os.environ.get("PORT", "8080"))
    print(f"Demo listening on http://{host}:{port}")
    HTTPServer((host, port), Handler).serve_forever()


if __name__ == "__main__":
    main()
