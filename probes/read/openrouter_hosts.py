"""Does OpenRouter still say publicly who runs a model and which hosts keep no data?

The harness reads both to hold an agent to chosen hosts (daimon_harness/catalog.py).
Needs no key. Run: uv run python probes/read/openrouter_hosts.py
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import base_url, compare, get_json

BASE = base_url("https://openrouter.ai/api/v1")
MODEL = "openai/gpt-oss-120b"


def rows(payload: object, *path: str) -> list[dict[str, object]]:
    for name in ("data", *path):
        payload = payload.get(name) if isinstance(payload, dict) else None
    return [row for row in payload if isinstance(row, dict)] if isinstance(payload, list) else []


def slug(row: dict[str, object]) -> str:
    return str(row.get("tag")).partition("/")[0]


def every(found: list[dict[str, object]], **types: type | tuple[type, ...]) -> bool:
    return bool(found) and all(isinstance(r.get(k), t) for r in found for k, t in types.items())


hosts_status, hosts = get_json(f"{BASE}/models/{MODEL}/endpoints")
private_status, private = get_json(f"{BASE}/endpoints/zdr")
names_status, names = get_json(f"{BASE}/providers")
missing_status, _ = get_json(f"{BASE}/models/{MODEL}-no-such-model/endpoints")
runs, keeps_none = rows(hosts, "endpoints"), rows(private)
known = {row.get("slug") for row in rows(names)}
shape = {"tag": str, "provider_name": str, "pricing": dict}
compare(
    __file__,
    {
        "hosts status": hosts_status,
        "no-data status": private_status,
        "names status": names_status,
        "unknown model status": missing_status,
        "each host has a tag, a name and prices": every(runs, **shape),
        "each host states its parameters and tier": every(runs, supported_parameters=list)
        and all("service_tier" in row for row in runs),
        "each no-data row names its model and says if prompts are kept for safety": every(
            keeps_none, model_id=str, safety_retention=bool, **shape
        ),
        "some no-data rows keep prompts for safety": any(r["safety_retention"] for r in keeps_none),
        "a tag starts with the slug a request names": {slug(r) for r in runs + keeps_none} <= known,
    },
)
