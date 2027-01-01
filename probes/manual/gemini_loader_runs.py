"""What the `gemini_loader_*` probes share: one contained run against the stand-in server.

Needs GEMINI_API_KEY, and STANDIN_URL and STANDIN_BEARER of a running, provider-reachable
`gemini_loader_standin.py`. With PROBE_RAW set, each measurement is also appended there.
"""

import base64
import hashlib
import hmac
import json
import os
import sys
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import base_url, clean_up, key

# mux.drivers.gemini.core.BASE_AGENT
AGENT = "antigravity-preview-09-2026"
MODEL = "gemini-4-neon"
LIVE = {"queued", "in_progress"}
STOP_AT = float(os.environ.get("PROBE_STOP_AT", time.time() + 1200))
LOCK = threading.Lock()


def raw(row: dict[str, object]) -> None:
    line = json.dumps(row)
    print(line, file=sys.stderr, flush=True)
    if path := os.environ.get("PROBE_RAW"):
        with LOCK, open(path, "a") as out:
            out.write(line + "\n")


class Label:
    """One bearer, and what the server recorded for it."""

    def __init__(self, parts: list[tuple[int, int]]) -> None:
        self.run = uuid.uuid4().hex[:12]
        self.secret = key("STANDIN_BEARER")
        label = json.dumps({"run": self.run, "parts": parts})
        self.bearer = f"{self.secret}.{base64.urlsafe_b64encode(label.encode()).decode()}"

    def word(self, name: str) -> str:
        digest = hashlib.sha256(self.secret.encode()).hexdigest()
        return hmac.new(digest.encode(), f"{self.run}|{name}".encode(), "sha256").hexdigest()[:10]

    def record(self) -> tuple[list[dict], float, float]:
        """The calls, the server clock's lead over this one, and that lead's error."""
        headers = {"Authorization": f"Bearer {self.bearer}"}
        best: tuple[list[dict], float, float] = ([], 0, float("inf"))
        with httpx.Client(headers=headers, timeout=30) as client:
            for _ in range(12):  # the first try also opens the connection
                sent = time.time()
                reply = client.post(key("STANDIN_URL") + "/record")
                back = time.time()
                if reply.status_code != 200:  # the host's front end, not the stand-in
                    time.sleep(1)
                    continue
                body = reply.json()
                if (doubt := (back - sent) / 2) < best[2]:
                    best = (body["events"], body["now"] - (sent + back) / 2, doubt)
        return best

    def mode(self, mode: str) -> None:
        """How the server treats this label from now on; see the stand-in."""
        headers = {"Authorization": f"Bearer {self.bearer}"}
        for _ in range(5):
            url = key("STANDIN_URL") + "/mode"
            if httpx.post(url, headers=headers, json={"mode": mode}, timeout=30).status_code == 200:
                return
            time.sleep(1)
        raise RuntimeError("the stand-in did not take the mode")

    def calls(self) -> list[dict]:
        return [event for event in self.record()[0] if event["method"] == "tools/call"]


def server(label: Label, *allowed: str) -> list[dict[str, object]]:
    return [
        {
            "type": "mcp_server",
            "name": "daimon_mcp",
            "url": key("STANDIN_URL") + "/mcp",
            "headers": {"Authorization": f"Bearer {label.bearer}"},
            "allowed_tools": [{"mode": "auto", "tools": list(allowed)}],
        }
    ]


class Runs:
    def __init__(self, client: httpx.Client, made: list[str]) -> None:
        self.client, self.made = client, made

    def _made(self, path: str) -> str:
        self.made.append(path)
        if journal := os.environ.get("PROBE_MADE"):
            with LOCK, open(journal, "a") as out:
                out.write(path + "\n")
        return path

    def environment(self) -> str:
        for _ in range(5):
            reply = self.client.post("/v1beta/environments", json={"network": "disabled"})
            if reply.status_code == 200:
                break
            time.sleep(2)
        reply.raise_for_status()
        ident = reply.json()["id"]
        self._made(f"/v1beta/environments/{ident}")
        return ident

    def start(
        self,
        tools: list,
        prompt: str,
        environment: str,
        previous: str | None = None,
        timeout: float = 120,
    ):
        """The create reply, and the clock just before the send and just after the reply."""
        body: dict[str, object] = {
            "agent": AGENT,
            "agent_config": {"type": "antigravity", "model": MODEL},
            "tools": tools,
            "environment": environment,
            "background": True,
            "store": True,
            "input": [{"type": "user_input", "content": [{"type": "text", "text": prompt}]}],
        }
        if previous:
            body["previous_interaction_id"] = previous
        sent = time.time()
        reply = self.client.post("/v1beta/interactions", json=body, timeout=timeout)
        back = time.time()
        if reply.status_code == 200:
            self._made(f"/v1beta/interactions/{reply.json()['id']}")
        return reply, sent, back

    def end(self, ident: str, every: float = 2) -> dict:
        """The run once it ended; its status is `cut` when this probe stopped it."""
        path, misses = f"/v1beta/interactions/{ident}", 0
        while time.time() < STOP_AT:
            try:
                reply = self.client.get(path)
                reply.raise_for_status()
                if (run := reply.json()).get("status") not in LIVE:
                    return run
                misses = 0
            except httpx.HTTPError:
                misses += 1
                if misses > 20:
                    raise
            time.sleep(every)
        self.client.post(f"{path}/cancel", json={})
        return {"status": "cut"}


def error_code(reply: httpx.Response) -> object:
    try:
        return reply.json()["error"].get("code")
    except (ValueError, KeyError, AttributeError):
        return None


def answer_text(run: dict) -> str:
    """Only what the model said, never a tool's result."""
    return json.dumps([s for s in run.get("steps") or [] if s.get("type") == "model_output"])


@contextmanager
def runs():
    headers = {"x-goog-api-key": key("GEMINI_API_KEY"), "Api-Revision": "2026-05-20"}
    made: list[str] = []
    host = base_url("https://generativelanguage.googleapis.com")
    with httpx.Client(base_url=host, headers=headers, timeout=120) as client:
        try:
            yield Runs(client, made)
        finally:
            clean_up(
                made,
                cancel=lambda path: client.post(f"{path}/cancel", json={}),
                delete=lambda path: client.delete(path).status_code,
            )
