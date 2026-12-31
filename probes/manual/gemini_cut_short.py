"""What does the stream of a Gemini run tell before the run is stopped, and when does a stop work?

Makes one environment without network and one short agent run, stops the run while it writes,
and deletes both. Costs a few cents. Needs GEMINI_API_KEY.
Run: uv run python probes/manual/gemini_cut_short.py

A reply that is cut short is billed for the tokens its stream told, a helper hands over the text
it was writing, and `core.turn.gemini` asks again while Gemini refuses to stop.

Not observed yet: the SDK documents the pieces of text and where the tokens are, and
`gemini_background_agent.json` saw that the stream tells them and that a stop works in the end.
"""

import json
import sys
import time
from pathlib import Path

import httpx
from daimon.core.turn.gemini import STOP_RETRY_S
from mux.drivers.gemini.core import BASE_AGENT
from mux.drivers.gemini.normalize import text_piece
from mux.drivers.gemini.usage import running_usage

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, compare, key

HOST = "https://generativelanguage.googleapis.com"
TASK = "Run `printf 4` in bash. Then count from 1 to 1000, one number a line, and write that only."


def ask(client: httpx.Client, method: str, path: str, body: object = None) -> httpx.Response:
    answer = client.request(method, path, json=body)
    if answer.status_code in {407, 408, 429} or answer.status_code >= 500:
        cannot_ask(f"HTTP {answer.status_code}")
    return answer


def look(client: httpx.Client) -> dict[str, object]:
    environment = ask(client, "POST", "/v1beta/environments", {"network": "disabled"}).json()["id"]
    path = None
    try:
        run = ask(
            client,
            "POST",
            "/v1beta/interactions",
            {
                "agent": BASE_AGENT,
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
        pieces, costed = 0, list[bool]()
        with client.stream("GET", path, params={"stream": "true"}) as stream:
            for line in stream.iter_lines():
                if not line.startswith("data: {"):
                    continue
                told = json.loads(line.removeprefix("data: "))
                if '"total_input_tokens"' in line:
                    costed.append(running_usage(told) is not None)
                pieces += bool(text_piece(told))
                if pieces == 3:
                    break
        stopped = 0
        for wait in (0.0, *STOP_RETRY_S):
            time.sleep(wait)
            stopped = ask(client, "POST", f"{path}/cancel", {}).status_code
            if stopped != 400:
                break
        return {
            "a message comes in pieces while it is written": pieces == 3,
            "the stream has told tokens by then": bool(costed),
            "it tells them where Daimon looks": all(costed),
            "a stop within Daimon's tries, once the stream is closed": stopped,
            "status after the stop": ask(client, "GET", path).json().get("status"),
        }
    finally:
        if path is not None:
            client.delete(path)
        client.delete(f"/v1beta/environments/{environment}")


if __name__ == "__main__":
    headers = {"x-goog-api-key": key("GEMINI_API_KEY"), "Api-Revision": "2026-05-20"}
    try:
        with httpx.Client(base_url=HOST, headers=headers, timeout=120) as client:
            seen = look(client)
    except httpx.TransportError as error:
        cannot_ask(type(error).__name__)
    compare(__file__, seen)
