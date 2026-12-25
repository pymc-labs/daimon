"""Does OpenRouter take the zero-retention fields the harness lays over a review's requests, and
does it have a host for the review model that keeps nothing?

Run: OPENROUTER_API_KEY=... uv run python probes/manual/openrouter_zero_retention.py
Costs a fraction of a cent. Creates nothing to delete.
"""

from __future__ import annotations

import os

import httpx
from daimon.core.github_reviews.workers import REVIEW_MODEL

FIELDS = {"provider": {"zdr": True, "data_collection": "deny"}}


def main() -> None:
    http = httpx.Client(
        base_url="https://openrouter.ai/api/v1",
        headers={"Authorization": f"Bearer {os.environ['OPENROUTER_API_KEY']}"},
        timeout=120,
    )
    model = REVIEW_MODEL.removeprefix("openrouter/")
    body = {"model": model, "messages": [{"role": "user", "content": "Say ok."}], "max_tokens": 200}
    listed = http.get("/endpoints/zdr").raise_for_status().json()["data"]
    keeps_nothing = {str(e["provider_name"]) for e in listed if e["model_id"] == model}
    print("hosts that keep nothing:", len(keeps_nothing))
    assert keeps_nothing, "no zero-retention host serves the review model"
    answer = http.post("/chat/completions", json={**body, **FIELDS})
    print("with the fields:", answer.status_code)
    assert answer.status_code == 200, answer.text
    host = answer.json()["provider"]
    print("the host that answered is on the list:", host in keeps_nothing)
    assert host in keeps_nothing, host
    # A field OpenRouter did not read would change nothing, so give it one it must refuse.
    refused = http.post(
        "/chat/completions",
        json={**body, "provider": {**FIELDS["provider"], "only": ["no-such-host"]}},
    )
    print("with no host left:", refused.status_code)
    assert refused.status_code == 404, refused.text


if __name__ == "__main__":
    main()
