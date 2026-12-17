"""A small demo MCP server behind Daimon's door, on the standard library and `daimon-door` only.

Install:  pip install "daimon-door @ git+https://github.com/pymc-labs/daimon@<commit>#subdirectory=packages/door"
Run:      SERVER_NAME=tools SERVER_WORKSPACE=discord:<guild id> \
          SIGNED_SERVER_PUBLIC_KEY='<the public key Daimon gave you>' python signed_server.py

`daimon_door` makes every check of Daimon's contract: the signed token on every request, for
the request's method (`Door.token`: only a tool call's token signs a document), and on every
tool call the audience document, the operation it authorizes and,
for a write, its approval (`Door.call`), after which a write runs on exactly the arguments that
were approved. What is left here is the server's own: its tools, whether each only reads
(`readOnlyHint`, which Daimon sorts them by), which writes need a person to ask for them in chat
(`NEEDS_A_PERSON`), and which notes a Space opens.

It is a demo. `serve` listens on HOST and PORT (default 127.0.0.1:8080) over plain HTTP: a real
server is reached over HTTPS. It keeps spent token ids in memory: a real server keeps them in one
table every process shares (`daimon_door.SpentIds`). Replace NOTES and the three tools with your
own data and tools.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import sys
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, HTTPServer

from daimon_door import (
    Document,
    Door,
    Identity,
    JsonValue,
    MemorySpentIds,
    Placed,
    Refused,
    SpentIds,
    request_method,
    write_result,
)

NAME = os.environ.get("SERVER_NAME", "")
WORKSPACE = os.environ.get("SERVER_WORKSPACE", "")
MAX_BODY = 1_000_000
"""The largest request body read, in bytes: a demo's guard against a body without end."""
DECIMAL = re.compile("[0-9]+")
NOT_OPEN = "Nothing changed: that Space is not open to you here."
NOTES = [
    {"space": "support", "text": "Refunds over 100 need a second person."},
    {"space": "sales", "text": "Renewal call with the Acme team on Friday."},
]
PUBLISHED: list[str] = []

Result = dict[str, JsonValue]
Tool = Callable[[Document, dict[str, JsonValue]], Result]


def answer(text: str, *, failed: bool = False) -> Result:
    return {"content": [{"type": "text", "text": text}], "isError": failed}


def open_spaces(document: Document) -> set[str]:
    """The Spaces Daimon opened for this call: only a placed call opens any. Spaces off, a call
    Daimon could not place, and a room outside every Space open none."""
    place = document.place
    return {space.name for space in place.spaces} if isinstance(place, Placed) else set()


def search_notes(document: Document, arguments: dict[str, JsonValue]) -> Result:
    """Search the notes your Spaces open to you."""
    opened = open_spaces(document)  # your own rule: a note opens with its Space
    found = [note["text"] for note in NOTES if note["space"] in opened]
    return answer("\n".join(found) or "Nothing in the Spaces open to you here.")


def add_note(document: Document, arguments: dict[str, JsonValue]) -> Result:
    """Add a note to one of your Spaces: its name and the text."""
    space, text = arguments.get("space"), arguments.get("text")
    if not isinstance(space, str) or space not in open_spaces(document):
        return write_result(NOT_OPEN, outcome="failed")
    if not isinstance(text, str):
        return write_result("Nothing changed: a note needs its text.", outcome="failed")
    NOTES.append({"space": space, "text": text})
    # A receipt, never data. When a write's outcome cannot be known (a service's answer was
    # lost), answer write_result(..., outcome="unconfirmed").
    return write_result(f"Added note {len(NOTES)}.")


def publish_note(document: Document, arguments: dict[str, JsonValue]) -> Result:
    """Publish a note of one of your Spaces on the public board: its name and the text. A person
    must ask for it in chat."""
    space, text = arguments.get("space"), arguments.get("text")
    if not isinstance(space, str) or space not in open_spaces(document):
        return write_result(NOT_OPEN, outcome="failed")
    if not isinstance(text, str):
        return write_result("Nothing changed: a note needs its text.", outcome="failed")
    PUBLISHED.append(text)
    return write_result(f"Published note {len(PUBLISHED)}.")


NOTE_SCHEMA: dict[str, JsonValue] = {
    "type": "object",
    "properties": {"space": {"type": "string"}, "text": {"type": "string"}},
    "required": ["space", "text"],
}
TOOLS: dict[str, tuple[Tool, bool, dict[str, JsonValue]]] = {
    # name: (what it runs, whether it only reads, the JSON Schema of its arguments)
    "search_notes": (search_notes, True, {"type": "object", "properties": {}}),
    "add_note": (add_note, False, NOTE_SCHEMA),
    "publish_note": (publish_note, False, NOTE_SCHEMA),
}
NEEDS_A_PERSON = {"publish_note"}
"""The writes only a person asking in chat may approve, on a card: never a routine, a saved
allow or any other approval without one. Give Daimon the same list."""


def make_door(
    keys: str, spent: SpentIds, *, issuer: str = "daimon", clock: Callable[[], float] = time.time
) -> Door:
    """This server's door: its one name and workspace, Daimon's public keys, which of its tools
    only read and which write, and which writes need a person."""
    reads = {name for name, (_, read_only, _) in TOOLS.items() if read_only}
    return Door(
        NAME,
        keys,
        workspace=WORKSPACE,
        spent=spent,
        reads=reads,
        writes=TOOLS.keys() - reads,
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
        checked = door.call(identity, params)  # refuses a tool that is not in TOOLS
        checked = door.recheck(checked, checked.tool)
    except Refused as refused:  # an error result; the tool does not run
        if refused.stage == "approval":
            return answer("Nothing changed: this change was not approved as sent.", failed=True)
        return answer("Nothing was done: Daimon's signed call could not be checked.", failed=True)
    run, _, _ = TOOLS[checked.tool]
    return run(checked.document, checked.arguments)


async def respond(door: Door, authorization: str, body: bytes) -> tuple[int, Result | None]:
    """One request to the server: its HTTP status and answer."""
    method, _ = request_method(body)  # as written; "" when the body names none
    try:  # every request, not only tool calls; a body with no method is checked as no tool call
        identity = await door.token(authorization, method)
    except Refused:
        return 401, {"error": "The signed identity was not accepted."}
    try:
        message: JsonValue = json.loads(body)
    except (ValueError, RecursionError):  # not JSON, or deeper than this machine's reader goes
        message = None
    if not method or not isinstance(message, dict):
        return 400, {"error": "The request is not JSON-RPC."}
    if not isinstance(params := message.get("params", {}), dict):
        return 400, {"error": "The request is not JSON-RPC."}
    request_id = message.get("id")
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
        """One request: its body read whole, at most `MAX_BODY` bytes, before the token is
        checked. This demo reads one `Content-Length` (none is an empty body), never a transfer
        coding. A body that ends early or a broken connection gets no answer."""
        lengths = self.headers.get_all("Content-Length") or ["0"]
        digits = lengths[0].lstrip("0") or "0"
        if (
            "Transfer-Encoding" in self.headers
            or len(lengths) > 1
            or not DECIMAL.fullmatch(lengths[0])
        ):
            status, reply = 400, {"error": "The request body needs one Content-Length."}
        elif len(digits) > len(str(MAX_BODY)) or int(digits) > MAX_BODY:
            status, reply = 413, {"error": f"A request body is at most {MAX_BODY} bytes."}
        else:
            try:
                body = self.rfile.read(int(digits))
            except ConnectionError:
                body = b""
            if len(body) != int(digits):
                self.close_connection = True
                return
            authorization = self.headers.get("Authorization", "")
            status, reply = asyncio.run(respond(self.door, authorization, body))
        raw = json.dumps(reply or {}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def main() -> None:
    if not NAME or not WORKSPACE:
        sys.exit(
            "Set SERVER_NAME to the name this server is registered under in Daimon, and "
            "SERVER_WORKSPACE to the chat workspace it serves (<platform>:<id>)."
        )
    Handler.door = make_door(os.environ["SIGNED_SERVER_PUBLIC_KEY"], MemorySpentIds())
    host, port = os.environ.get("HOST", "127.0.0.1"), int(os.environ.get("PORT", "8080"))
    print(f"Demo listening on http://{host}:{port}")
    HTTPServer((host, port), Handler).serve_forever()


if __name__ == "__main__":
    main()
