"""Wire shape of the tenant map a hub login bakes into its token.

The OAuth proxy embeds whatever ``_extract_upstream_claims`` returns under the
``upstream_claims`` key of the issued JWT and surfaces it again as
``AccessToken.claims["upstream_claims"]`` on every request. Both providers
encode with ``encode_hub_claims``; the middleware decodes with
``decode_hub_claims``. Anything malformed decodes to ``None`` so a token from
an older deployment fails closed rather than half-parsing.

The tenant map is a snapshot taken when the token is issued or refreshed. The
hub tools re-check each tenant's readiness against the database on every
call, so an uninstall or archive takes effect immediately; workspace
*membership* is only as fresh as the token. On Slack that is per request,
because the token verifier's ``auth.test`` fails the moment the user leaves
the workspace. On Discord the token is validated but guild membership is
re-read only on refresh, so a removed member keeps a guild's daimons for at
most the access token's upstream lifetime.

The token library refuses to verify a token whose encoded payload is over 8,000
characters, which about 30 workspaces reach, and every call carries the token in a
header. A map over ``INLINE_CLAIMS_MAX_BYTES`` is therefore kept in the hub's
encrypted store and the token carries only its key. Smaller maps stay in the token.
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Mapping, Sequence
from typing import Any, TypeGuard, cast, get_args

from daimon.adapters.mcp.hub.identity import HubIdentity
from daimon.core.hub_identity import HubTenant
from daimon.core.stores.domain import Platform
from key_value.aio.protocols import AsyncKeyValue

UPSTREAM_CLAIMS_KEY = "upstream_claims"
STORED_CLAIMS_KEY = "stored_claims"
STORED_CLAIMS_COLLECTION = "daimon-hub-claims"
#: 8,000 encoded characters hold 6,000 bytes; the rest is for the token's other claims.
INLINE_CLAIMS_MAX_BYTES = 5_000
# Neither platform says how long its refresh token lasts; FastMCP would assume a year.
REFRESH_EXPIRY_S = 30 * 24 * 60 * 60
_PLATFORMS: frozenset[str] = frozenset(get_args(Platform))


def encode_hub_claims(
    *, platform: Platform, platform_user_id: str, tenants: Sequence[HubTenant]
) -> dict[str, Any]:
    return {
        "platform": platform,
        "platform_user_id": platform_user_id,
        "tenants": [
            {
                "tenant_id": str(t.tenant_id),
                "account_id": str(t.account_id),
                "workspace_id": t.workspace_id,
                "workspace_name": t.workspace_name,
            }
            for t in tenants
        ],
    }


async def compact_hub_claims(
    claims: dict[str, Any], *, store: AsyncKeyValue, ttl: int
) -> dict[str, Any]:
    """The claims to put in a token: as they are, or a key to them when they are large."""
    size = len(json.dumps(claims, ensure_ascii=False, separators=(",", ":")).encode())
    if size <= INLINE_CLAIMS_MAX_BYTES:
        return claims
    key = uuid.uuid4().hex
    await store.put(key, claims, collection=STORED_CLAIMS_COLLECTION, ttl=ttl)
    return {STORED_CLAIMS_KEY: key}


async def expand_hub_claims(
    claims: dict[str, Any], *, store: AsyncKeyValue
) -> dict[str, Any] | None:
    """Undo ``compact_hub_claims``. None when the stored claims are gone."""
    raw = claims.get(UPSTREAM_CLAIMS_KEY)
    if not isinstance(raw, Mapping) or STORED_CLAIMS_KEY not in raw:
        return claims
    key = str(cast("Mapping[str, object]", raw)[STORED_CLAIMS_KEY])
    stored = await store.get(key, collection=STORED_CLAIMS_COLLECTION)
    return None if stored is None else {**claims, UPSTREAM_CLAIMS_KEY: stored}


def decode_hub_claims(claims: Mapping[str, Any]) -> HubIdentity | None:
    raw = claims.get(UPSTREAM_CLAIMS_KEY)
    if not isinstance(raw, Mapping):
        return None
    raw = cast("Mapping[str, Any]", raw)
    platform = raw.get("platform")
    user = raw.get("platform_user_id")
    tenants_raw = raw.get("tenants")
    if platform not in _PLATFORMS or not isinstance(user, str) or not isinstance(tenants_raw, list):
        return None
    tenants: list[HubTenant] = []
    for entry in cast("list[object]", tenants_raw):
        if not isinstance(entry, Mapping):
            return None
        entry = cast("Mapping[str, Any]", entry)
        try:
            tenants.append(
                HubTenant(
                    tenant_id=uuid.UUID(str(entry["tenant_id"])),
                    account_id=uuid.UUID(str(entry["account_id"])),
                    workspace_id=str(entry["workspace_id"]),
                    workspace_name=str(entry["workspace_name"]),
                )
            )
        except (KeyError, ValueError):
            return None
    return HubIdentity(
        platform=cast(Platform, platform), platform_user_id=user, tenants=tuple(tenants)
    )


_WORKSPACE_ID = re.compile(r"[A-Za-z0-9_-]+")


def has_controls(value: str) -> bool:
    return any(ord(character) < 32 or 127 <= ord(character) <= 159 for character in value)


def valid_workspace_id(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and _WORKSPACE_ID.fullmatch(value) is not None


def valid_platform_user_id(value: object) -> TypeGuard[str]:
    return (
        isinstance(value, str)
        and bool(value)
        and value == value.strip()
        and not has_controls(value)
    )


def _valid_workspace_name(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and bool(value.strip()) and not has_controls(value)


def workspace_name(value: object, workspace_id: str) -> str:
    return value if _valid_workspace_name(value) else workspace_id


def decode_personal_claims(claims: Mapping[str, Any]) -> HubIdentity | None:
    raw = claims.get(UPSTREAM_CLAIMS_KEY)
    if not isinstance(raw, Mapping):
        return None
    raw = cast("Mapping[str, object]", raw)
    if set(raw) != {"platform", "platform_user_id", "tenants"}:
        return None
    platform = raw["platform"]
    tenants = raw["tenants"]
    if (
        not isinstance(platform, str)
        or platform not in ("discord", "slack")
        or not valid_platform_user_id(raw["platform_user_id"])
        or not isinstance(tenants, list)
        or len(cast("list[object]", tenants)) != 1
    ):
        return None
    entry = cast("list[object]", tenants)[0]
    if not isinstance(entry, Mapping):
        return None
    entry = cast("Mapping[str, object]", entry)
    if set(entry) != {"tenant_id", "account_id", "workspace_id", "workspace_name"}:
        return None
    if not valid_workspace_id(entry["workspace_id"]) or not _valid_workspace_name(
        entry["workspace_name"]
    ):
        return None
    for value in (entry["tenant_id"], entry["account_id"]):
        if not isinstance(value, str):
            return None
        try:
            if str(uuid.UUID(value)) != value:
                return None
        except ValueError:
            return None
    return decode_hub_claims(claims)
