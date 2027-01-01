"""The stand-in MCP server the `gemini_loader_*` probes call. Standard library only.

It serves synthetic text in parts. Each part ends with the ticket of the next one, and the
last with a closing word, so a caller that lost a part can neither go on nor know the word.
A bearer is `<secret>.<label>`: the label (base64 JSON) names the run and its parts. The
server holds only the secret's SHA-256, in STANDIN_BEARER_SHA256, and logs nothing. Every
route answers 401 without the bearer. POST /record returns what one label's calls did.
POST /mode makes the server refuse one label on purpose: `401`, `500`, `close`, or `slow 30`
to hold its tools listing for 30 seconds. `normal` ends that.
"""

import base64
import hashlib
import hmac
import json
import os
import random
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DIGEST = os.environ["STANDIN_BEARER_SHA256"]
WORDS = (
    "amber",
    "basin",
    "cedar",
    "delta",
    "ember",
    "fable",
    "glade",
    "harbor",
    "island",
    "jasper",
    "kettle",
    "lantern",
    "meadow",
    "nectar",
    "orchard",
    "pebble",
    "quartz",
    "river",
    "saddle",
    "timber",
    "umbra",
    "valley",
    "willow",
    "yonder",
    "zephyr",
)
TEXT = {"type": "string"}
TOOLS = [
    {
        "name": "load_part",
        "description": "Load one part of a text by its ticket. Each part ends with the next one.",
        "inputSchema": {"type": "object", "properties": {"ticket": TEXT}, "required": ["ticket"]},
    },
    {
        "name": "other_part",
        "description": "Load a separate short text.",
        "inputSchema": {"type": "object", "properties": {}},
    },
]
EVENTS: dict[str, list[dict[str, object]]] = {}
MODES: dict[str, str] = {}
LOCK = threading.Lock()


def word(run: str, name: object) -> str:
    return hmac.new(DIGEST.encode(), f"{run}|{name}".encode(), "sha256").hexdigest()[:10]


def sizes(label: dict) -> list[int]:
    return [size for size, count in label["parts"] for _ in range(count)]


def part(label: dict, ticket: str) -> tuple[int, str]:
    """The part `ticket` opens, by number from 1, or 0 when it opens none."""
    run, plan = label["run"], sizes(label)
    tickets = ["start", *(word(run, number) for number in range(2, len(plan) + 1))]
    if ticket not in tickets:
        return 0, "No part has this ticket."
    number = tickets.index(ticket) + 1
    end = (
        f"\nEnd of part {number}. Now call load_part with ticket {tickets[number]}"
        if number < len(plan)
        else f"\nThis was the last part. The closing word is {word(run, 'closing')}"
    )
    head = f"Part {number} of {len(plan)}.\n"
    room = max(0, plan[number - 1] - len(head) - len(end))
    chosen = random.Random(number).choices(WORDS, k=room // 5 + 1)
    return number, head + " ".join(chosen)[:room].ljust(room, ".") + end


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_: object) -> None:
        pass

    def reply(self, status: int, body: object = None) -> None:
        data = b"" if body is None else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def label(self) -> dict | None:
        given = self.headers.get("Authorization", "").removeprefix("Bearer ")
        secret, _, label = given.partition(".")
        if not hmac.compare_digest(hashlib.sha256(secret.encode()).hexdigest(), DIGEST):
            return None
        try:
            return json.loads(base64.urlsafe_b64decode(label))
        except ValueError:
            return None

    def do_GET(self) -> None:
        self.reply(401 if self.label() is None else 405)

    do_DELETE = do_PUT = do_HEAD = do_PATCH = do_OPTIONS = do_GET

    def do_POST(self) -> None:
        arrived = time.time()
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        label = self.label()
        if label is None:
            return self.reply(401)
        if self.path == "/record":
            with LOCK:
                return self.reply(200, {"now": time.time(), "events": EVENTS.get(label["run"], [])})
        if self.path == "/mode":
            with LOCK:
                MODES[label["run"]] = json.loads(body)["mode"]
            return self.reply(200, {})
        if self.path != "/mcp":
            return self.reply(404)
        call = json.loads(body)
        method, event = call.get("method"), {"at": arrived, "method": call.get("method")}
        with LOCK:
            mode, _, seconds = MODES.get(label["run"], "normal").partition(" ")
        event["mode"] = mode
        refused = mode in {"401", "500", "close"}
        if refused or (mode == "slow" and method == "tools/list"):
            with LOCK:
                EVENTS.setdefault(label["run"], []).append(event)
        if mode == "close":
            self.close_connection = True
            return self.connection.shutdown(socket.SHUT_RDWR)
        if refused:
            return self.reply(int(mode))
        result: object = {}
        if method == "initialize":
            result = {
                "protocolVersion": call["params"]["protocolVersion"],
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "standin", "version": "1"},
            }
        elif method == "tools/list":
            if mode == "slow":
                time.sleep(float(seconds))
            result = {"tools": TOOLS}
        elif method == "tools/call":
            tool = call["params"]["name"]
            if tool == "load_part":
                given = str((call["params"].get("arguments") or {}).get("ticket", ""))
                number, text = part(label, given)
            else:
                number, text = 1, f"The other word is {word(label['run'], 'other')}"
            event |= {"tool": tool, "part": number, "bytes": len(text)}
            result = {"content": [{"type": "text", "text": text}], "isError": number == 0}
        if not (mode == "slow" and method == "tools/list"):
            with LOCK:
                EVENTS.setdefault(label["run"], []).append(event)
        if "id" not in call:
            return self.reply(202)
        self.reply(200, {"jsonrpc": "2.0", "id": call["id"], "result": result})


class Server(ThreadingHTTPServer):
    request_queue_size = 128

    def handle_error(self, *_: object) -> None:
        pass  # a caller that left; log nothing


if __name__ == "__main__":
    Server(("", int(os.environ["PORT"])), Handler).serve_forever()
