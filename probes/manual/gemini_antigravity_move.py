"""Do threads and named agents made on the old Antigravity agent keep working?

Runs a short thread on OLD and continues it on NEW, then makes a named agent on OLD and
runs it once. Deletes the agent and the environment. Costs a few cents. Needs
GEMINI_API_KEY.
Run: uv run python probes/manual/gemini_antigravity_move.py

`mux.drivers.gemini.core.BASE_AGENT` (NEW) and `PRIOR_BASE_AGENTS` (OLD) rest on these facts.
"""

import secrets
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, compare, key

HOST = "https://generativelanguage.googleapis.com"
OLD, NEW = "antigravity-preview-05-2026", "antigravity-preview-09-2026"
CONFIG = {"type": "antigravity", "model": "gemini-4-neon", "max_total_tokens": 20_000}


def ask(client: httpx.Client, method: str, path: str, body: object = None) -> httpx.Response:
    answer = client.request(method, path, json=body)
    if answer.status_code in {407, 408, 429} or answer.status_code >= 500:
        cannot_ask(f"HTTP {answer.status_code}")
    return answer


def run(client: httpx.Client, body: dict[str, object]) -> tuple[int, str | None, str | None]:
    """The start status, the run's id and its final status."""
    started = ask(
        client,
        "POST",
        "/v1beta/interactions",
        {
            **body,
            "tools": [],
            "background": True,
            "store": True,
            "input": [{"type": "user_input", "content": [{"type": "text", "text": "Say ok."}]}],
        },
    )
    if started.status_code != 200:
        return started.status_code, None, None
    id_ = started.json()["id"]
    for _ in range(60):
        status = ask(client, "GET", f"/v1beta/interactions/{id_}").json().get("status")
        if status not in {"queued", "in_progress"}:
            return 200, id_, status
        time.sleep(1)
    ask(client, "POST", f"/v1beta/interactions/{id_}/cancel", {})
    return 200, id_, "timed out"


def look(client: httpx.Client) -> dict[str, object]:
    environment = ask(client, "POST", "/v1beta/environments", {"network": "disabled"}).json()["id"]
    agent = f"probe-move-{secrets.token_hex(4)}"
    try:
        _, first, first_status = run(
            client, {"agent": OLD, "agent_config": CONFIG, "environment": environment}
        )
        continued = run(
            client,
            {
                "agent": NEW,
                "agent_config": CONFIG,
                "environment": environment,
                "previous_interaction_id": first,
            },
        )
        made = ask(
            client,
            "POST",
            "/v1beta/agents",
            {"id": agent, "base_agent": OLD, "agent_config": CONFIG, "tools": []},
        ).status_code
        named = run(client, {"agent": agent, "environment": environment})
        return {
            "a thread on the old agent finishes": first_status,
            "the thread goes on with the new agent": continued[0],
            "the continued run's status": continued[2],
            "a named agent can still be made on the old agent": made,
            "a named agent on the old agent runs": named[2],
        }
    finally:
        client.delete(f"/v1beta/agents/{agent}")
        client.delete(f"/v1beta/environments/{environment}")


if __name__ == "__main__":
    headers = {"x-goog-api-key": key("GEMINI_API_KEY"), "Api-Revision": "2026-05-20"}
    try:
        with httpx.Client(base_url=HOST, headers=headers, timeout=120) as client:
            seen = look(client)
    except httpx.TransportError as error:
        cannot_ask(type(error).__name__)
    compare(__file__, seen)
