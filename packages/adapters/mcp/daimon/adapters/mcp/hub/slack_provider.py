"""Slack login for the /slack/mcp hub mount.

FastMCP has no Slack provider, and Slack's OAuth differs from the generic
proxy in three ways this module absorbs:

- The authorize endpoint takes ``user_scope`` for a user (xoxp) grant;
  ``scope`` would request bot scopes and install the app again.
- ``oauth.v2.access`` returns the user token under ``authed_user.access_token``.
  The proxy reads ``access_token`` at the top level, so the token client here
  performs the exchange itself and lifts the user token up.
- Slack does not support PKCE, so it is not forwarded upstream.

``_extract_upstream_claims`` runs once per exchange with the lifted response,
which already carries ``team.id``, ``team.name`` and ``authed_user.id``; no
second Slack call is needed to build the tenant map. The verifier runs
``auth.test`` per request so a token revoked upstream stops working
immediately rather than at the next refresh (non-rotating Slack tokens never
refresh).
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, cast
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx
from daimon.adapters.mcp.hub.claims import (
    REFRESH_EXPIRY_S,
    encode_hub_claims,
    valid_platform_user_id,
    valid_workspace_id,
)
from daimon.adapters.mcp.hub.personal import (
    BindableHubOAuthProxy,
    PersonalBinding,
    personal_identity_response,
    personal_login_for_grant,
    previous_refresh_identity,
)
from daimon.core.hub_identity import resolve_hub_tenants
from daimon.core.platform_sign_in import SLACK_TOKEN_URL, exchange_slack_user_code
from daimon.core.slack_oauth import SLACK_USER_SCOPES
from fastmcp.server.auth import AccessToken, TokenVerifier
from key_value.aio.protocols import AsyncKeyValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from mcp.server.auth.provider import TokenError

SLACK_AUTHORIZE_URL = "https://slack.com/oauth/v2/authorize"
SLACK_AUTH_TEST_URL = "https://slack.com/api/auth.test"
# Non-rotating xoxp tokens carry no expiry; cap the issued login at 30 days.
_FALLBACK_EXPIRY_S = 30 * 24 * 60 * 60


async def _slack_auth_test(http: httpx.AsyncClient, token: str) -> httpx.Response:
    return await http.post(SLACK_AUTH_TEST_URL, headers={"Authorization": f"Bearer {token}"})


async def _personal_slack_proof(
    http: httpx.AsyncClient, *, access_token: str
) -> tuple[str, str, object] | None:
    def read_proof(body: object) -> tuple[str, str, object]:
        proof = cast("Mapping[str, object]", body)
        user_id, team_id = proof.get("user_id"), proof.get("team_id")
        if not valid_platform_user_id(user_id) or not valid_workspace_id(team_id):
            raise ValueError
        return user_id, team_id, proof.get("team")

    return await personal_identity_response(
        "slack",
        http.post(
            SLACK_AUTH_TEST_URL,
            headers={"Authorization": f"Bearer {access_token}"},
            follow_redirects=False,
        ),
        read_proof,
    )


class SlackTokenVerifier(TokenVerifier):
    def __init__(
        self,
        *,
        http_client: httpx.AsyncClient | None = None,
        binding: Callable[[], PersonalBinding | None] | None = None,
    ) -> None:
        super().__init__()
        self._http = http_client or httpx.AsyncClient(timeout=10.0)
        self._binding = binding

    async def verify_token(self, token: str) -> AccessToken | None:
        if self._binding is not None and self._binding() is not None:
            proof = await _personal_slack_proof(self._http, access_token=token)
            if proof is None:
                return None
            user_id, team_id, _ = proof
        else:
            response = await _slack_auth_test(self._http, token)
            if response.status_code != 200:
                return None
            body = response.json()
            if not body.get("ok"):
                return None
            user_id, team_id = str(body["user_id"]), str(body["team_id"])
        return AccessToken(
            token=token,
            client_id="slack",
            scopes=[],
            expires_at=None,
            claims={"sub": user_id, "team_id": team_id},
        )


class _SlackTokenClient:
    """Stand-in for authlib's client: an exchange calls only ``fetch_token`` and ``aclose``."""

    def __init__(self, *, http: httpx.AsyncClient, client_id: str, client_secret: str) -> None:
        self._http = http
        self.client_id = client_id
        self.client_secret = client_secret

    async def fetch_token(
        self, *, url: str, code: str, redirect_uri: str, **_: object
    ) -> dict[str, Any]:
        grant = await exchange_slack_user_code(
            self._http,
            client_id=self.client_id,
            client_secret=self.client_secret,
            code=code,
            redirect_uri=redirect_uri,
            url=url,
        )
        team = {"id": grant.team_id, "name": grant.team_name}
        lifted: dict[str, Any] = {
            "access_token": grant.access_token,
            "token_type": "bearer",
            "scope": grant.scope,
            "team": {k: v for k, v in team.items() if v is not None},
            "authed_user": {"id": grant.user_id},
        }
        if grant.expires_in is not None:
            lifted["expires_in"] = grant.expires_in
        if grant.refresh_token:
            lifted["refresh_token"] = grant.refresh_token
        return lifted

    async def aclose(self) -> None:
        """The proxy closes its client after each exchange; the provider keeps this HTTP client."""


class SlackHubProvider(BindableHubOAuthProxy):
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
        self._http = http_client or httpx.AsyncClient(timeout=10.0)
        super().__init__(
            upstream_authorization_endpoint=SLACK_AUTHORIZE_URL,
            upstream_token_endpoint=SLACK_TOKEN_URL,
            upstream_client_id=client_id,
            upstream_client_secret=client_secret,
            token_verifier=SlackTokenVerifier(
                http_client=self._http, binding=lambda: self.personal_binding
            ),
            base_url=base_url,
            forward_pkce=False,
            client_storage=client_storage,
            jwt_signing_key=jwt_signing_key,
            allowed_client_redirect_uris=allowed_client_redirect_uris,
            fallback_access_token_expiry_seconds=_FALLBACK_EXPIRY_S,
            fallback_refresh_token_expiry_seconds=REFRESH_EXPIRY_S,
        )
        self._session_factory = session_factory

    def _build_upstream_authorize_url(self, txn_id: str, transaction: dict[str, Any]) -> str:
        url = super()._build_upstream_authorize_url(txn_id, transaction)
        parts = urlsplit(url)
        query = [(k, v) for k, v in parse_qsl(parts.query) if k != "scope"]
        query.append(("user_scope", ",".join(SLACK_USER_SCOPES)))
        return urlunsplit(parts._replace(query=urlencode(query)))

    def _create_upstream_oauth_client(self) -> _SlackTokenClient:  # pyright: ignore[reportIncompatibleMethodOverride]
        secret = self._upstream_client_secret
        return _SlackTokenClient(
            http=self._http,
            client_id=self._upstream_client_id,
            client_secret=secret.get_secret_value() if secret is not None else "",
        )

    async def _extract_upstream_claims(self, idp_tokens: dict[str, Any]) -> dict[str, Any] | None:
        binding = self.personal_binding
        previous = previous_refresh_identity()
        if binding is not None and previous is not None:
            access_token = idp_tokens.get("access_token")
            if not isinstance(access_token, str) or not access_token:
                raise TokenError("invalid_grant", "Sign in to Daimon again.")
            proof = await _personal_slack_proof(self._http, access_token=access_token)
            if proof is None:
                raise TokenError("invalid_grant", "Sign in to Daimon again.")
            user_id, team_id, name = proof
        elif binding is not None:
            team = idp_tokens.get("team")
            authed_user = idp_tokens.get("authed_user")
            if not isinstance(team, Mapping) or not isinstance(authed_user, Mapping):
                raise TokenError("invalid_grant", "Sign in to Daimon again.")
            raw_team, raw_user = (
                cast("Mapping[str, object]", team),
                cast("Mapping[str, object]", authed_user),
            )
            team_id, user_id = raw_team.get("id"), raw_user.get("id")
            if not valid_platform_user_id(team_id) or not valid_platform_user_id(user_id):
                raise TokenError("invalid_grant", "Sign in to Daimon again.")
            name = raw_team.get("name")
        else:
            return await self._ordinary_claims(idp_tokens)
        identity = await personal_login_for_grant(
            binding.sessions,
            binding.resource,
            platform_user_id=user_id,
            workspaces=[(team_id, name)],
            previous=previous,
        )
        if identity is None:
            raise TokenError("invalid_grant", "Sign in to Daimon again.")
        return encode_hub_claims(
            platform=identity.platform,
            platform_user_id=identity.platform_user_id,
            tenants=identity.tenants,
        )

    async def _ordinary_claims(self, idp_tokens: dict[str, Any]) -> dict[str, Any]:
        team: dict[str, Any] = idp_tokens.get("team") or {}
        authed_user: dict[str, Any] = idp_tokens.get("authed_user") or {}
        team_id = str(team["id"])
        user_id = str(authed_user["id"])
        tenants = await resolve_hub_tenants(
            self._session_factory,
            platform="slack",
            platform_user_id=user_id,
            workspaces=[(team_id, str(team.get("name") or team_id))],
        )
        return encode_hub_claims(platform="slack", platform_user_id=user_id, tenants=tenants)

    def _cookie_name(self, base_name: str) -> str:
        return super()._cookie_name(f"{base_name}_SLACK")
