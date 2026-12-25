"""How does a public MCP server that wants no sign-in answer initialize, a list and a read call?

Our stand-in for a connection's server (`daimon.testing.connection_server`) is shaped on these
facts: the protocol version, the server's name and version, the event stream the answers come
in, no session id, one page of tools, and the result a tool gives. Needs no key.
Run: uv run python probes/read/mcp_public_server.py
"""

import http.client
import json
import sys
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import HTTP_TIMEOUT, MAX_BODY_BYTES, base_url, cannot_ask, compare, no_redirect

URL = base_url("https://mcp.deepwiki.com/mcp")
HEADERS = {
    "Accept": "application/json, text/event-stream",
    "Content-Type": "application/json",
    "User-Agent": "example-client",
}
OPENER = no_redirect()


def post(message: dict[str, object]) -> tuple[int, str, str | None, dict[str, object] | None]:
    """A message's status, content type, session id and reply (its one event, or its JSON)."""
    request = urllib.request.Request(
        URL, data=json.dumps(message).encode(), headers=HEADERS, method="POST"
    )
    try:
        with OPENER.open(request, timeout=HTTP_TIMEOUT) as response:
            body = response.read(MAX_BODY_BYTES).decode()
            kind = response.headers.get("content-type", "").split(";")[0]
            session = response.headers.get("mcp-session-id")
            status = response.status
    except urllib.error.HTTPError as error:
        error.close()
        if error.code in {407, 408, 429} or 500 <= error.code < 600:
            cannot_ask(f"HTTP {error.code}")
        return error.code, "", None, None
    except (OSError, ValueError, http.client.HTTPException) as error:
        cannot_ask(type(error).__name__)
    if not body.strip():
        return status, kind, session, None
    if kind == "text/event-stream":
        data = [line[5:].strip() for line in body.splitlines() if line.startswith("data:")]
        body = "".join(data)
    try:
        reply = json.loads(body)
    except ValueError:
        cannot_ask("not JSON")
    return status, kind, session, reply if isinstance(reply, dict) else None


def result_of(reply: dict[str, object] | None) -> dict[str, object]:
    found = reply.get("result") if reply else None
    return found if isinstance(found, dict) else {}


init = {"name": "example-client", "version": "1.0"}
status, kind, session, reply = post(
    {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": init},
    }
)
opened = result_of(reply)
info = opened.get("serverInfo")
capabilities = opened.get("capabilities")
done, _, _, _ = post({"jsonrpc": "2.0", "method": "notifications/initialized"})
_, _, _, listing = post({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
listed = result_of(listing)
tools = listed.get("tools")
tools = tools if isinstance(tools, list) and all(isinstance(t, dict) for t in tools) else []
read = next((t for t in tools if t.get("name") == "read_wiki_structure"), None)
_, _, _, called = post(
    {
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {
            "name": "read_wiki_structure",
            "arguments": {"repoName": "modelcontextprotocol/modelcontextprotocol"},
        },
    }
)
answer = result_of(called)
skip: set[str] = set()
if answer.get("isError") is not False:
    skip.update(("tool result keys", "tool result is an error"))
compare(
    __file__,
    {
        "initialize status": status,
        "initialize content type": kind,
        "protocol version": opened.get("protocolVersion"),
        "server info keys": sorted(info) if isinstance(info, dict) else None,
        "server capabilities": sorted(capabilities) if isinstance(capabilities, dict) else None,
        "session id sent": session is not None,
        "initialized status": done,
        "list result keys": sorted(listed),
        "tool keys": sorted({key for tool in tools for key in tool}),
        "tool has annotations": any("annotations" in tool for tool in tools),
        "read tool needs": (
            sorted(read["inputSchema"].get("required", []))  # pyright: ignore[reportAttributeAccessIssue]
            if read and isinstance(read.get("inputSchema"), dict)
            else None
        ),
        "tool result keys": sorted(answer),
        "tool result is an error": answer.get("isError"),
    },
    skip=skip,
)
