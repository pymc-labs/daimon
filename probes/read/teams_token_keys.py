"""Does Microsoft still publish the keys and issuer the Teams adapter checks tokens with?

The Teams SDK takes the issuer as a constant and the key address by replacing the end of the
metadata address (microsoft_teams/api/auth/cloud_environment.py, apps/auth/token_validator.py).
Needs no key. Run: uv run python probes/read/teams_token_keys.py
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import base_url, compare, get_json


def has_usable_signing_key(payload: object) -> bool:
    keys = payload.get("keys") if isinstance(payload, dict) else None
    return isinstance(keys, list) and any(
        isinstance(key, dict)
        and key.get("kty") == "RSA"
        and key.get("use", "sig") == "sig"
        and key.get("alg", "RS256") == "RS256"
        and all(isinstance(value := key.get(field), str) and value for field in ("kid", "n", "e"))
        for key in keys
    )


BASE = base_url("https://login.botframework.com")

status, metadata = get_json(f"{BASE}/v1/.well-known/openidconfiguration")
keys_status, keys = get_json(f"{BASE}/v1/.well-known/keys")
published = metadata if isinstance(metadata, dict) else {}
issuer = published.get("issuer")
jwks_uri = published.get("jwks_uri")
algorithms = published.get("id_token_signing_alg_values_supported")
skip: set[str] = set()
if status != 200:
    skip.update(("issuer", "jwks_uri", "signing algorithms"))
if keys_status != 200:
    skip.add("has a usable signing key")
compare(
    __file__,
    {
        "metadata status": status,
        "issuer": issuer if isinstance(issuer, str) else None,
        "jwks_uri": jwks_uri if isinstance(jwks_uri, str) else None,
        "signing algorithms": (
            algorithms
            if isinstance(algorithms, list) and all(isinstance(value, str) for value in algorithms)
            else None
        ),
        "keys status": keys_status,
        "has a usable signing key": has_usable_signing_key(keys),
    },
    skip=skip,
)
