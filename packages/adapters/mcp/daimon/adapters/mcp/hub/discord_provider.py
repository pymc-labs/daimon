"""Discord login for the /discord/mcp hub mount.

Built on FastMCP's ``DiscordProvider``. The one addition that matters is
``_extract_upstream_claims``: the proxy calls it once per code exchange (and
again on refresh) with Discord's raw token response, and embeds the return
value in the token it issues. That is where the user's guilds are fetched,
intersected with installed tenants, and turned into the tenant map every hub
tool reads. Fetching here rather than per request means one Discord call per
login instead of one per tool call.

The consent cookie name carries a platform suffix because the Slack proxy
shares this origin and both would otherwise write the same ``__Host-`` cookie
at ``path=/``, invalidating each other's in-flight authorizations.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast

import httpx
from daimon.adapters.mcp.hub.claims import (
    REFRESH_EXPIRY_S,
    compact_hub_claims,
    encode_hub_claims,
    expand_hub_claims,
)
from daimon.adapters.mcp.hub.personal import (
    BindableHubOAuthProxy,
    personal_identity_response,
    personal_login_for_grant,
    previous_refresh_identity,
)
from daimon.core.hub_identity import resolve_hub_tenants
from daimon.core.platform_sign_in import (
    DISCORD_API,
    DISCORD_GUILDS_PAGE,
    fetch_discord_workspaces,
)
from fastmcp.server.auth.auth import AccessToken
from fastmcp.server.auth.providers.discord import DiscordProvider
from key_value.aio.protocols import AsyncKeyValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from mcp.server.auth.provider import TokenError

_SCOPES = ["identify", "guilds"]


def _discord_id(value: object) -> str:
    if not isinstance(value, Mapping):
        raise ValueError
    raw = cast("Mapping[str, object]", value).get("id")
    if not isinstance(raw, str) or not raw.isascii() or not raw.isdecimal():
        raise ValueError
    if raw.startswith("0") or len(raw) > 20 or int(raw) >= 1 << 64:
        raise ValueError
    return raw


async def _personal_discord_proof(
    http: httpx.AsyncClient, *, access_token: str
) -> tuple[str, list[tuple[str, object]]] | None:
    headers = {"Authorization": f"Bearer {access_token}"}
    user = await personal_identity_response(
        "discord",
        http.get(f"{DISCORD_API}/users/@me", headers=headers, follow_redirects=False),
        _discord_id,
    )
    if user is None:
        return None

    seen: set[str] = set()

    def read_page(body: object) -> list[tuple[str, object]]:
        if not isinstance(body, list):
            raise ValueError
        rows = cast("list[object]", body)
        if len(rows) > DISCORD_GUILDS_PAGE:
            raise ValueError
        page: list[tuple[str, object]] = []
        for row in rows:
            guild = _discord_id(row)
            if guild in seen:
                raise ValueError
            seen.add(guild)
            page.append((guild, cast("Mapping[str, object]", row).get("name")))
        return page

    guilds: list[tuple[str, object]] = []
    params: dict[str, str | int] = {"limit": DISCORD_GUILDS_PAGE}
    while True:
        page = await personal_identity_response(
            "discord",
            http.get(
                f"{DISCORD_API}/users/@me/guilds",
                headers=headers,
                params=params,
                follow_redirects=False,
            ),
            read_page,
        )
        if page is None:
            return None
        guilds.extend(page)
        if len(page) < DISCORD_GUILDS_PAGE:
            return user, guilds
        params["after"] = page[-1][0]


class DaimonDiscordProvider(BindableHubOAuthProxy, DiscordProvider):
    def __init__(
        self,
        *,
        client_id: str,
        client_secret: str,
        base_url: str,
        session_factory: async_sessionmaker[AsyncSession],
        client_storage: AsyncKeyValue,
        jwt_signing_key: bytes,
        allowed_client_redirect_uris: list[str],
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        super().__init__(
            client_id=client_id,
            client_secret=client_secret,
            base_url=base_url,
            required_scopes=_SCOPES,
            client_storage=client_storage,
            jwt_signing_key=jwt_signing_key,
            allowed_client_redirect_uris=allowed_client_redirect_uris,
            fallback_refresh_token_expiry_seconds=REFRESH_EXPIRY_S,
            http_client=http_client,
        )
        self._session_factory = session_factory
        self._claims_store = client_storage
        self._http = http_client or httpx.AsyncClient(timeout=10.0)

    async def _extract_upstream_claims(self, idp_tokens: dict[str, Any]) -> dict[str, Any] | None:
        binding = self.personal_binding
        if binding is not None:
            access_token = idp_tokens.get("access_token")
            if not isinstance(access_token, str) or not access_token:
                raise TokenError("invalid_grant", "Sign in to Daimon again.")
            proof = await _personal_discord_proof(self._http, access_token=access_token)
            if proof is None:
                raise TokenError("invalid_grant", "Sign in to Daimon again.")
            user_id, guilds = proof
            identity = await personal_login_for_grant(
                binding.sessions,
                binding.resource,
                platform_user_id=user_id,
                workspaces=guilds,
                previous=previous_refresh_identity(),
            )
            if identity is None:
                raise TokenError("invalid_grant", "Sign in to Daimon again.")
            return encode_hub_claims(
                platform=identity.platform,
                platform_user_id=identity.platform_user_id,
                tenants=identity.tenants,
            )
        user_id, guilds = await fetch_discord_workspaces(
            self._http, access_token=str(idp_tokens["access_token"])
        )
        tenants = await resolve_hub_tenants(
            self._session_factory, platform="discord", platform_user_id=user_id, workspaces=guilds
        )
        claims = encode_hub_claims(platform="discord", platform_user_id=user_id, tenants=tenants)
        return await compact_hub_claims(claims, store=self._claims_store, ttl=REFRESH_EXPIRY_S)

    async def load_access_token(self, token: str) -> AccessToken | None:
        access = await super().load_access_token(token)
        if not isinstance(access, AccessToken):
            return None
        claims = await expand_hub_claims(access.claims, store=self._claims_store)
        return None if claims is None else access.model_copy(update={"claims": claims})

    def _cookie_name(self, base_name: str) -> str:
        return super()._cookie_name(f"{base_name}_DISCORD")
