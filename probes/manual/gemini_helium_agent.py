"""Does the Antigravity agent Daimon pins run Gemini Helium?

Makes one environment without network and one short agent run, and deletes the
environment. Costs a few cents. Needs GEMINI_API_KEY.
Run: uv run python probes/manual/gemini_helium_agent.py

`gemini-helium` in `mux.profiles.gemini.OPT_IN_MODELS` rests on these facts.
"""

import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, compare, key

HOST = "https://generativelanguage.googleapis.com"
# mux.drivers.gemini.core.BASE_AGENT
AGENT = "antigravity-preview-09-2026"


def ask(client: httpx.Client, method: str, path: str, body: object = None) -> httpx.Response:
    answer = client.request(method, path, json=body)
    if answer.status_code in {407, 408, 429} or answer.status_code >= 500:
        cannot_ask(f"HTTP {answer.status_code}")
    return answer


def look(client: httpx.Client) -> dict[str, object]:
    environment = ask(client, "POST", "/v1beta/environments", {"network": "disabled"}).json()["id"]
    try:
        started = ask(
            client,
            "POST",
            "/v1beta/interactions",
            {
                "agent": AGENT,
                "agent_config": {
                    "type": "antigravity",
                    "model": "gemini-helium",
                    "max_total_tokens": 20_000,
                },
                "tools": [],
                "environment": environment,
                "background": True,
                "store": True,
                "input": [{"type": "user_input", "content": [{"type": "text", "text": "Say ok."}]}],
            },
        )
        run: dict[str, object] = {}
        if started.status_code == 200:
            path = f"/v1beta/interactions/{started.json()['id']}"
            for _ in range(60):
                run = ask(client, "GET", path).json()
                if run.get("status") not in {"queued", "in_progress"}:
                    break
                time.sleep(1)
            else:
                ask(client, "POST", f"{path}/cancel", {})
        return {
            "a Helium run on the pinned agent is accepted": started.status_code,
            "the run's status": run.get("status"),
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
