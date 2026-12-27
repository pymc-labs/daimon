"""Check that a plain Gemini review answer has no code-execution part.

Run with GEMINI_API_KEY: uv run python probes/manual/gemini_plain_review.py
This call creates no environment, file or stored interaction. Its expected fact
is a hypothesis until the lead runs the probe; never print the answer text.
"""

import sys
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, compare, key


def look(client: httpx.Client) -> dict[str, object]:
    response = client.post(
        "/v1beta/models/gemini-4-neon:generateContent",
        json={
            "contents": [
                {
                    "role": "user",
                    "parts": [{"text": "Read this as text: print(4). Reply with one sentence."}],
                }
            ],
            "generationConfig": {"maxOutputTokens": 256},
        },
    )
    if response.status_code in {407, 408, 429} or response.status_code >= 500:
        cannot_ask(f"HTTP {response.status_code}")
    if response.status_code != 200:
        cannot_ask(f"HTTP {response.status_code}")
    data = response.json()
    parts = [
        part
        for candidate in data.get("candidates", [])
        for part in candidate.get("content", {}).get("parts", [])
    ]
    return {
        "plain answer has no code-execution part": all(
            "executableCode" not in part and "codeExecutionResult" not in part for part in parts
        ),
    }


if __name__ == "__main__":
    with httpx.Client(
        base_url="https://generativelanguage.googleapis.com",
        headers={"x-goog-api-key": key("GEMINI_API_KEY")},
        timeout=120,
    ) as client:
        compare(__file__, look(client))
