"""Check deletion of one stored provider run by id, in three independent samples.

Each sample makes a tiny run with a synthetic prompt and deletes its own id.
Needs GEMINI_API_KEY and costs a few cents. Run:
uv run python probes/manual/gemini_stored_run_delete.py

Expected statuses were observed in three live samples on 2026-12-29; this
script itself has not been run with a provider key.
"""

import sys
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, compare, key


def sample(client: httpx.Client) -> tuple[int, int]:
    started = client.post(
        "/v1beta/interactions",
        json={
            "model": "gemini-4-neon",
            "input": [{"type": "user_input", "content": [{"type": "text", "text": "Say ok."}]}],
            "tools": [],
            "background": True,
            "store": True,
        },
    )
    if started.status_code != 200:
        cannot_ask(f"create HTTP {started.status_code}")
    run_id = started.json()["id"]
    path = f"/v1beta/interactions/{run_id}"
    deleted: httpx.Response | None = None
    try:
        deleted = client.delete(path)
        read = client.get(path)
    finally:
        if deleted is None or deleted.status_code != 200:
            client.delete(path)
    if deleted.status_code in {407, 408, 429} or deleted.status_code >= 500:
        cannot_ask(f"delete HTTP {deleted.status_code}")
    return deleted.status_code, read.status_code


if __name__ == "__main__":
    with httpx.Client(
        base_url="https://generativelanguage.googleapis.com",
        headers={"x-goog-api-key": key("GEMINI_API_KEY"), "Api-Revision": "2026-05-20"},
        timeout=120,
    ) as client:
        seen = [sample(client) for _ in range(3)]
    compare(
        __file__,
        {
            "delete responses": [item[0] for item in seen],
            "reads after deletion": [item[1] for item in seen],
        },
    )
