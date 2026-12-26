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

from typing import Any

import httpx
from daimon.adapters.mcp.hub.claims import (
    REFRESH_EXPIRY_S,
    compact_hub_claims,
    encode_hub_claims,
    expand_hub_claims,
)
from daimon.core.hub_identity import resolve_hub_tenants
from daimon.core.platform_sign_in import fetch_discord_workspaces
from fastmcp.server.auth.auth import AccessToken
from fastmcp.server.auth.providers.discord import DiscordProvider
from key_value.aio.protocols import AsyncKeyValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from mcp.server.auth.provider import TokenError

_SCOPES = ["identify", "guilds"]


class DaimonDiscordProvider(DiscordProvider):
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
        try:
            user_id, guilds = await fetch_discord_workspaces(
                self._http, access_token=str(idp_tokens["access_token"])
            )
        except httpx.HTTPStatusError as error:
            if error.response.status_code != 401:
                raise
            # The person took the access back, for one: only a new sign-in helps.
            raise TokenError(
                "invalid_grant", "Discord no longer accepts this sign-in. Sign in again."
            ) from None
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
