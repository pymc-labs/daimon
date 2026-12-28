"""Can a background Gemini agent run be followed for its cost, and stopped, by its id?

Makes one environment without network and one short agent run, and deletes the
environment. Costs a few cents. Needs GEMINI_API_KEY.
Run: uv run python probes/manual/gemini_background_agent.py

`core.github_reviews.workers.NeonWorker` rests on these facts.
"""

import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, compare, key

HOST = "https://generativelanguage.googleapis.com"
TASK = "Run `sleep 20` in bash three times, one call after the other, then say done."


def ask(client: httpx.Client, method: str, path: str, body: object = None) -> httpx.Response:
    answer = client.request(method, path, json=body)
    if answer.status_code in {407, 408, 429} or answer.status_code >= 500:
        cannot_ask(f"HTTP {answer.status_code}")
    return answer


def usage_events(lines: Iterator[str]) -> Iterator[bool]:
    for line in lines:
        if line.startswith("data: {"):
            yield '"total_input_tokens"' in line


def empty_tools_command(client: httpx.Client, environment: str) -> bool:
    """The 2026-12-26 live check saw code_execution_call even with tools: []."""
    started = ask(
        client,
        "POST",
        "/v1beta/interactions",
        {
            "agent": "antigravity-preview-05-2026",
            "agent_config": {
                "type": "antigravity",
                "model": "gemini-4-neon",
                "max_total_tokens": 10_000,
            },
            "tools": [],
            "environment": environment,
            "background": True,
            "store": True,
            "input": [
                {
                    "type": "user_input",
                    "content": [{"type": "text", "text": "Run `printf 4` in bash, then say done."}],
                }
            ],
        },
    )
    if started.status_code != 200:
        return False
    path = f"/v1beta/interactions/{started.json()['id']}"
    for _ in range(30):
        run = ask(client, "GET", path).json()
        if any(step.get("type") == "code_execution_call" for step in run.get("steps", [])):
            return True
        if run.get("status") not in {"queued", "in_progress"}:
            return False
        time.sleep(1)
    ask(client, "POST", f"{path}/cancel", {})
    return False


def look(client: httpx.Client) -> dict[str, object]:
    typed = ask(client, "POST", "/v1beta/environments", {"type": "remote", "network": "disabled"})
    if typed.status_code == 200:
        ask(client, "DELETE", f"/v1beta/environments/{typed.json()['id']}")
    environment = ask(client, "POST", "/v1beta/environments", {"network": "disabled"}).json()["id"]
    try:
        run = ask(
            client,
            "POST",
            "/v1beta/interactions",
            {
                "agent": "antigravity-preview-05-2026",
                "agent_config": {
                    "type": "antigravity",
                    "model": "gemini-4-neon",
                    "max_total_tokens": 100_000,
                },
                "tools": [{"type": "code_execution"}],
                "environment": environment,
                "background": True,
                "store": True,
                "input": [{"type": "user_input", "content": [{"type": "text", "text": TASK}]}],
            },
        ).json()["id"]
        path = f"/v1beta/interactions/{run}"
        # One reader stays attached while the run is polled and a stop is tried.
        seen, close = threading.Event(), threading.Event()

        def read() -> None:
            with client.stream("GET", path, params={"stream": "true"}) as stream:
                for costed in usage_events(stream.iter_lines()):
                    if costed:
                        seen.set()
                    if close.is_set():
                        return

        reader = threading.Thread(target=read, daemon=True)
        reader.start()
        told = seen.wait(60)
        polled = ask(client, "GET", path).json()
        attached = ask(client, "POST", f"{path}/cancel", {}).status_code
        close.set()
        reader.join(60)
        detached = 0
        for _ in range(10):
            detached = ask(client, "POST", f"{path}/cancel", {}).status_code
            if detached == 200:
                break
            time.sleep(3)
        ended = ask(client, "GET", path).json()
        return {
            "an environment with a type is refused": typed.status_code,
            "the event stream reports tokens while the run goes on": told,
            "a plain read reports tokens while the run goes on": bool(polled.get("usage")),
            "cancel while a stream is attached": attached,
            "cancel after the stream is closed": detached,
            "status after the cancel": ended.get("status"),
            "an empty tools list still lets the agent run a command": empty_tools_command(
                client, environment
            ),
        }
    finally:
        client.delete(f"/v1beta/environments/{environment}")


if __name__ == "__main__":
    headers = {"x-goog-api-key": key("GEMINI_API_KEY"), "Api-Revision": "2026-05-20"}
    try:
        with httpx.Client(base_url=HOST, headers=headers, timeout=120) as client:
            seen = look(client)
    except httpx.TransportError as error:
        cannot_ask(type(error).__name__)
    compare(__file__, seen)
