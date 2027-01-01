"""Which `agent_config` settings may a run of a named agent still carry?

Makes one named agent, and for each case one environment without network and one tiny run, and
deletes them. Costs a few cents. Needs GEMINI_API_KEY.
Run: uv run python probes/manual/gemini_named_agent_limits.py

A run on the base agent takes a token limit (`daimon.core.github_reviews.workers` sends one);
a run of a named agent takes the model and nothing else. Our turns send only the model.
"""

import secrets
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, clean_up, compare, key

HOST = "https://generativelanguage.googleapis.com"
# mux.drivers.gemini.core.BASE_AGENT
BASE = "antigravity-preview-09-2026"
MODEL = {"type": "antigravity", "model": "gemini-4-neon"}
LIMIT = {**MODEL, "max_total_tokens": 20_000}


def ask(client: httpx.Client, method: str, path: str, body: object = None) -> httpx.Response:
    answer = client.request(method, path, json=body)
    if answer.status_code in {407, 408, 429} or answer.status_code >= 500:
        cannot_ask(f"HTTP {answer.status_code}")
    return answer


def sample(client: httpx.Client, made: list[str], agent: str, config: object) -> dict[str, object]:
    environment = ask(client, "POST", "/v1beta/environments", {"network": "disabled"})
    if environment.status_code != 200:
        cannot_ask(f"environment HTTP {environment.status_code}")
    made.append(f"/v1beta/environments/{environment.json()['id']}")
    request: dict[str, object] = {
        "agent": agent,
        "environment": environment.json()["id"],
        "background": True,
        "store": True,
        "input": [{"type": "user_input", "content": [{"type": "text", "text": "Say ok."}]}],
    }
    if config is not None:
        request["agent_config"] = config
    created = ask(client, "POST", "/v1beta/interactions", request)
    if created.status_code != 200:
        words = str(created.json().get("error", {}).get("message", ""))
        return {"create": created.status_code, "names the model as the exception": "model" in words}
    path = f"/v1beta/interactions/{created.json()['id']}"
    made.append(path)
    for _ in range(60):
        read = ask(client, "GET", path)
        if read.status_code != 200:
            return {"create": 200, "read": read.status_code}
        if read.json().get("status") not in {"queued", "in_progress"}:
            return {"create": 200, "status": read.json().get("status")}
        time.sleep(1)
    cannot_ask("the run did not end")


def look(client: httpx.Client) -> dict[str, object]:
    made: list[str] = []
    name = f"probe-limits-{secrets.token_hex(4)}"
    try:
        agent = ask(
            client,
            "POST",
            "/v1beta/agents",
            {"id": name, "base_agent": BASE, "agent_config": MODEL, "tools": []},
        )
        if agent.status_code != 200:
            cannot_ask(f"agent HTTP {agent.status_code}")
        made.append(f"/v1beta/agents/{name}")
        return {
            "base agent, with a token limit": sample(client, made, BASE, LIMIT),
            "named agent, with a token limit": sample(client, made, name, LIMIT),
            "named agent, with the model only": sample(client, made, name, MODEL),
        }
    finally:
        clean_up(
            made,
            cancel=lambda path: client.post(f"{path}/cancel", json={}),
            delete=lambda path: client.delete(path).status_code,
        )


if __name__ == "__main__":
    headers = {"x-goog-api-key": key("GEMINI_API_KEY"), "Api-Revision": "2026-05-20"}
    try:
        with httpx.Client(base_url=HOST, headers=headers, timeout=120) as client:
            seen = look(client)
    except httpx.TransportError as error:
        cannot_ask(type(error).__name__)
    compare(__file__, seen)
