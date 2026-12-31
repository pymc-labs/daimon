"""Do a cancel reply and a run's stream events name the requested run?

Makes three environments without network and three short agent runs, and deletes them.
Costs a few cents. Needs GEMINI_API_KEY.
Run: uv run python probes/manual/gemini_cancel_and_stream_ids.py

`mux.drivers.gemini.transport` refuses a checked cancel reply that names another run, or none.
The stream facts are what `mux.testing.drivers.gemini.edge.stream_events` states.
"""

import json
import sys
import time
from collections.abc import Iterator
from contextlib import suppress
from pathlib import Path
from typing import cast

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, compare, key

HOST = "https://generativelanguage.googleapis.com"
# mux.drivers.gemini.core.BASE_AGENT
AGENT = "antigravity-preview-09-2026"
ECHO = {
    "type": "function",
    "name": "echo",
    "description": "Echo text back.",
    "parameters": {
        "type": "object",
        "properties": {"text": {"type": "string"}},
        "required": ["text"],
    },
}
LONG = "Write a detailed 1500 word essay on the history of the bicycle. Do not call any tool."
SHORT = "Write three short sentences about bicycles. Do not call any tool."
CALL = "Call the echo tool with the text hi. Do nothing else until it returns."


def ask(client: httpx.Client, method: str, path: str, body: object = None) -> httpx.Response:
    answer = client.request(method, path, json=body)
    if answer.status_code in {407, 408, 429} or answer.status_code >= 500:
        cannot_ask(f"HTTP {answer.status_code}")
    return answer


def start(client: httpx.Client, made: list[str], text: str) -> str:
    """The path of a new background run in its own environment."""
    environment = ask(client, "POST", "/v1beta/environments", {"network": "disabled"})
    if environment.status_code != 200:
        cannot_ask(f"environment HTTP {environment.status_code}")
    made.append(f"/v1beta/environments/{environment.json()['id']}")
    run = ask(
        client,
        "POST",
        "/v1beta/interactions",
        {
            "agent": AGENT,
            "agent_config": {
                "type": "antigravity",
                "model": "gemini-4-neon",
                "max_total_tokens": 30_000,
            },
            "tools": [ECHO],
            "environment": environment.json()["id"],
            "background": True,
            "store": True,
            "input": [{"type": "user_input", "content": [{"type": "text", "text": text}]}],
        },
    )
    if run.status_code != 200:
        cannot_ask(f"create HTTP {run.status_code}")
    path = f"/v1beta/interactions/{run.json()['id']}"
    made.append(path)
    return path


def wait(client: httpx.Client, path: str, wanted: str) -> None:
    for _ in range(90):
        status = ask(client, "GET", path).json().get("status")
        if status == wanted:
            return
        if status not in {"queued", "in_progress"}:
            break
        time.sleep(1)
    cannot_ask(f"the run did not reach {wanted}")


def cancel(client: httpx.Client, path: str) -> dict[str, object]:
    answer = ask(client, "POST", f"{path}/cancel", {})
    if answer.status_code != 200:
        return {"http": answer.status_code}
    run = answer.json()
    return {
        "http": 200,
        "content type": answer.headers.get("content-type", "").split(";")[0],
        # `steps` and `usage` come only when the run has any, which differs between samples.
        "keys": sorted(run.keys() - {"steps", "usage"}),
        "names the requested run": run.get("id") == path.rsplit("/", 1)[-1],
        "has an environment_id": bool(run.get("environment_id")),
        "status": run.get("status"),
    }


def events(lines: Iterator[str]) -> Iterator[tuple[str, dict[str, object]]]:
    """Each event's kind, and its data's fields: none when the data is not a JSON object."""
    kind = ""
    for line in lines:
        if line.startswith("event:"):
            kind = line.removeprefix("event:").strip()
        elif line.startswith("data:"):
            try:
                data = json.loads(line.removeprefix("data:"))
            except ValueError:
                data = None
            yield kind, data if isinstance(data, dict) else {}


def stream(client: httpx.Client, path: str) -> dict[str, object]:
    """Where each kind of event names the run, and with which status, in order."""
    requested = path.rsplit("/", 1)[-1]
    named: list[list[object]] = []
    steps_without_id = True
    with client.stream("GET", path, params={"stream": "true"}) as answer:
        if answer.status_code in {407, 408, 429} or answer.status_code >= 500:
            cannot_ask(f"stream HTTP {answer.status_code}")
        if answer.status_code != 200:
            return {"http": answer.status_code}
        for kind, data in events(answer.iter_lines()):
            if kind.startswith("step."):
                steps_without_id &= not data.keys() & {"id", "interaction", "interaction_id"}
            elif kind == "interaction.status_update":
                same = data.get("interaction_id") == requested
                named.append([kind, "interaction_id", same, data.get("status")])
            elif isinstance(data.get("interaction"), dict):
                run = cast(dict[str, object], data["interaction"])
                same = run.get("id") == requested and bool(run.get("environment_id"))
                named.append([kind, "interaction.id, environment_id", same, run.get("status")])
            else:
                named.append([kind, sorted(data)])
    return {"http": 200, "events": named, "step events carry no id": steps_without_id}


def look(client: httpx.Client) -> dict[str, object]:
    made: list[str] = []
    try:
        generating = start(client, made, LONG)
        time.sleep(2)
        wait(client, generating, "in_progress")
        seen: dict[str, object] = {"cancel while generating": cancel(client, generating)}
        wait(client, generating, "cancelled")
        seen["cancel again once ended"] = cancel(client, generating)
        seen["stream of the cancelled run"] = stream(client, generating)

        waiting = start(client, made, CALL)
        wait(client, waiting, "requires_action")
        seen["cancel while waiting for a tool result"] = cancel(client, waiting)

        short = start(client, made, SHORT)
        seen["stream while the run goes on"] = stream(client, short)
        wait(client, short, "completed")
        seen["stream of the ended run"] = stream(client, short)
        return seen
    finally:
        # Newest first, so each run goes before its environment.
        for path in reversed(made):
            with suppress(httpx.TransportError):
                if "/interactions/" in path:
                    client.post(f"{path}/cancel", json={})
                client.delete(path)


if __name__ == "__main__":
    headers = {"x-goog-api-key": key("GEMINI_API_KEY"), "Api-Revision": "2026-05-20"}
    try:
        with httpx.Client(base_url=HOST, headers=headers, timeout=120) as client:
            seen = look(client)
    except httpx.TransportError as error:
        cannot_ask(type(error).__name__)
    compare(__file__, seen)
