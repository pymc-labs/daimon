"""Does reading an environment's file root tell a key whether it holds that environment?

Makes one environment without network, reads its file root, reads and deletes an id of
the same shape that was never made, then deletes the environment and reads it again.
Costs nothing. Needs GEMINI_API_KEY. Run:
uv run python probes/manual/gemini_environment_held.py

Last run on 2026-12-31 against a test project. `core.turn.gemini_retention` rests on
these facts: a delete answers 200 either way, so the read decides.
"""

import sys
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, compare, key


def ask(client: httpx.Client, method: str, path: str, **kwargs: object) -> int:
    status = client.request(method, path, **kwargs).status_code  # type: ignore[arg-type]
    if status in {407, 408, 429} or status >= 500:
        cannot_ask(f"HTTP {status}")
    return status


def never_made(environment: str) -> str:
    """The same length and alphabet, six characters changed."""
    middle = len(environment) // 2
    changed = "".join(
        ("2" if ch != "2" else "3") if ch.isdigit() else ("b" if ch != "b" else "c")
        for ch in environment[middle : middle + 6]
    )
    return environment[:middle] + changed + environment[middle + 6 :]


if __name__ == "__main__":
    with httpx.Client(
        base_url="https://generativelanguage.googleapis.com",
        headers={"x-goog-api-key": key("GEMINI_API_KEY"), "Api-Revision": "2026-05-20"},
        timeout=120,
    ) as client:
        made = client.post("/v1beta/environments", json={"network": "disabled"})
        if made.status_code != 200:
            cannot_ask(f"create HTTP {made.status_code}")
        environment = made.json()["id"]
        other = never_made(environment)
        root = "/v1beta/environments/{}/files"
        page = {"page_size": "1"}
        seen: dict[str, object] = {}
        try:
            seen["read of a held environment"] = ask(
                client, "GET", root.format(environment), params=page
            )
            seen["read of one never made"] = ask(client, "GET", root.format(other), params=page)
            if seen["read of one never made"] == 404:  # never delete what a read found
                seen["delete of one never made"] = ask(
                    client, "DELETE", f"/v1beta/environments/{other}"
                )
            seen["read of the held one after that"] = ask(
                client, "GET", root.format(environment), params=page
            )
        finally:
            deleted = client.delete(f"/v1beta/environments/{environment}").status_code
        seen["delete of the held one"] = deleted
        seen["read after its deletion"] = ask(client, "GET", root.format(environment), params=page)
        seen["delete repeated"] = ask(client, "DELETE", f"/v1beta/environments/{environment}")
    compare(__file__, seen)
