"""Does a stored run say which model it ran on?

Makes three environments without network and three tiny agent runs, and deletes them.
Costs a few cents. Needs GEMINI_API_KEY.
Run: uv run python probes/manual/gemini_run_states_its_model.py

`mux.drivers.gemini.core.stated_model` reads the model a lost send ran on from here.
"""

import sys
import time
from contextlib import suppress
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, compare, key

HOST = "https://generativelanguage.googleapis.com"
# mux.drivers.gemini.core.BASE_AGENT
AGENT = "antigravity-preview-09-2026"
MODELS = ("gemini-4-neon", "gemini-3.8-flash", "gemini-3.5-flash-lite")


def ask(client: httpx.Client, method: str, path: str, body: object = None) -> httpx.Response:
    answer = client.request(method, path, json=body)
    if answer.status_code in {407, 408, 429} or answer.status_code >= 500:
        cannot_ask(f"HTTP {answer.status_code}")
    return answer


def says(answer: httpx.Response) -> dict[str, object]:
    run = answer.json()
    return {"agent_config": run.get("agent_config"), "has a top-level model": "model" in run}


def sample(client: httpx.Client, made: list[str], model: str) -> dict[str, object]:
    environment = ask(client, "POST", "/v1beta/environments", {"network": "disabled"})
    if environment.status_code != 200:
        cannot_ask(f"environment HTTP {environment.status_code}")
    made.append(f"/v1beta/environments/{environment.json()['id']}")
    created = ask(
        client,
        "POST",
        "/v1beta/interactions",
        {
            "agent": AGENT,
            "agent_config": {"type": "antigravity", "model": model, "max_total_tokens": 20_000},
            "tools": [],
            "environment": environment.json()["id"],
            "background": True,
            "store": True,
            "input": [{"type": "user_input", "content": [{"type": "text", "text": "Say ok."}]}],
        },
    )
    if created.status_code != 200:
        return {"create": created.status_code}
    path = f"/v1beta/interactions/{created.json()['id']}"
    made.append(path)
    for _ in range(60):
        read = ask(client, "GET", path)
        if read.status_code != 200:
            return {"create": 200, "read": read.status_code}
        if read.json().get("status") not in {"queued", "in_progress"}:
            return {
                "create": 200,
                "create reply": says(created),
                "read": 200,
                "read once ended": says(read),
                "status": read.json().get("status"),
            }
        time.sleep(1)
    cannot_ask("the run did not end")


def look(client: httpx.Client) -> dict[str, object]:
    made: list[str] = []
    try:
        return {f"a run created with {model}": sample(client, made, model) for model in MODELS}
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
