"""Does OpenRouter keep the rules check's request to hosts that keep nothing, and refuse when none
is left?

Needs OPENROUTER_API_KEY. Two tiny requests, a fraction of a cent. Creates nothing.
Run: uv run python probes/manual/openrouter_no_retention.py
"""

import importlib.util
import sys
from pathlib import Path
from typing import NoReturn

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, compare, key

_SCRIPT = Path(__file__).resolve().parents[2] / "scripts/ci/rules_check.py"


def main() -> NoReturn:
    spec = importlib.util.spec_from_file_location("rules_check", _SCRIPT)
    assert spec and spec.loader
    check = importlib.util.module_from_spec(spec)
    sys.modules["rules_check"] = check
    spec.loader.exec_module(check)
    headers = {"Authorization": f"Bearer {key('OPENROUTER_API_KEY')}"}
    body = {
        "model": check.MODEL,
        "messages": [{"role": "user", "content": 'Answer with the JSON {"ok": true}'}],
        "response_format": {"type": "json_object"},
        "max_tokens": 500,
        "usage": {"include": True},
    }
    try:
        with httpx.Client(
            base_url="https://openrouter.ai/api/v1", headers=headers, timeout=120
        ) as http:
            listed = http.get("/endpoints/zdr").raise_for_status().json()["data"]
            answer = http.post("/chat/completions", json={**body, "provider": check.PROVIDER})
            told = answer.raise_for_status().json()
            # The answer names the checkpoint that the "latest" name stands for.
            hosts = {row["provider_name"] for row in listed if row["model_id"] == told["model"]}
            # A field it did not read would change nothing, so give it one it must refuse.
            nobody = {**check.PROVIDER, "only": ["no-such-host"]}
            refused = http.post("/chat/completions", json={**body, "provider": nobody})
    except httpx.HTTPError as error:
        cannot_ask(type(error).__name__)
    compare(
        __file__,
        {
            "a host that keeps nothing serves the model": bool(hosts),
            "the host that answered keeps nothing": told["provider"] in hosts,
            "the answer says what it cost": isinstance(told["usage"].get("cost"), float),
            "with no host left it answers": refused.status_code,
        },
    )


if __name__ == "__main__":
    main()
