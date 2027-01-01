"""Find the authorization server behind an MCP URL (MCP authorization spec).

Order, per the spec: the `resource_metadata` URL a 401 advertises in
`WWW-Authenticate`, then the path-based and root `.well-known` protected
resource documents, then the authorization server's own metadata under
`/.well-known/oauth-authorization-server` (path-aware first) with the OIDC
document as the fallback. Every step is one GET with an injected client;
nothing here retries or swallows — a server that cannot be discovered raises
`McpOAuthDiscoveryError` naming the last URL tried.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import cast
from urllib.parse import urljoin, urlparse

import httpx
from daimon.core.errors import DaimonError
from daimon.core.mcp_oauth.models import AuthorizationServerMetadata, ProtectedResourceMetadata
from daimon.core.mcp_oauth.urls import McpUrlError, assert_public_https_url
from daimon.core.mcp_rpc import (
    INITIALIZE_BODY,
    PROTOCOL_VERSION,
    mcp_headers,
    mcp_request,
    open_mcp_session,
)
from pydantic import BaseModel, JsonValue

_RESOURCE_METADATA_RE = re.compile(r'resource_metadata="([^"]+)"', re.IGNORECASE)


class McpOAuthDiscoveryError(DaimonError):
    """No authorization server could be found for the MCP URL."""


class _NotMetadata(Exception):
    """A 200 answer that is not a metadata document. Never leaves discovery."""


@dataclass(frozen=True, slots=True)
class McpProbe:
    """One unauthenticated (or bearer) `initialize` against the server."""

    status_code: int
    resource_metadata_url: str | None

    @property
    def accepts_bearer(self) -> bool:
        return self.status_code < 400

    @property
    def rejects_credentials(self) -> bool:
        return self.status_code in (401, 403)


"""`(mcp_server_url, bearer_token) -> McpProbe`; the token forms' injectable check."""


@dataclass(frozen=True, slots=True)
class OAuthDiscovery:
    resource: ProtectedResourceMetadata | None
    authorization_server: AuthorizationServerMetadata
    authorization_server_url: str
    """The issuer URL whose metadata answered. Its host is where the document was
    fetched from; a document whose own `issuer` is another one is not used."""


async def probe_mcp_server(
    http: httpx.AsyncClient, *, mcp_server_url: str, bearer_token: str | None = None
) -> McpProbe:
    """POST an MCP `initialize` and report how the server answered.

    Used at the token form to refuse a rejected token before it is stored,
    and before an OAuth flow to learn where the server's metadata lives.
    """
    assert_public_https_url(mcp_server_url, what="connection URL")
    headers = {
        "Accept": "application/json, text/event-stream",
        "MCP-Protocol-Version": PROTOCOL_VERSION,
    }
    if bearer_token is not None:
        headers["Authorization"] = f"Bearer {bearer_token}"
    response = await http.post(mcp_server_url, json=INITIALIZE_BODY, headers=headers)
    match = _RESOURCE_METADATA_RE.search(response.headers.get("www-authenticate", ""))
    return McpProbe(
        status_code=response.status_code,
        resource_metadata_url=match.group(1) if match else None,
    )


def protected_resource_urls(mcp_server_url: str, advertised: str | None) -> list[str]:
    """The metadata documents to try, in spec order.

    The URL a 401 advertises is honoured only on the MCP server's own host
    over https: RFC 9728 derives the document from the resource itself, and
    fetching an arbitrary advertised URL from inside the deployment would be a
    blind request to wherever a hostile server pointed.
    """
    parsed = urlparse(mcp_server_url)
    base = f"{parsed.scheme}://{parsed.netloc}"
    urls: list[str] = []
    if advertised:
        hinted = urlparse(advertised)
        if hinted.scheme == "https" and hinted.netloc == parsed.netloc:
            urls.append(advertised)
    if parsed.path and parsed.path != "/":
        urls.append(urljoin(base, f"/.well-known/oauth-protected-resource{parsed.path}"))
    urls.append(urljoin(base, "/.well-known/oauth-protected-resource"))
    return urls


def authorization_server_urls(issuer: str) -> list[str]:
    parsed = urlparse(issuer)
    base = f"{parsed.scheme}://{parsed.netloc}"
    path = parsed.path.rstrip("/")
    if path:
        return [
            urljoin(base, f"/.well-known/oauth-authorization-server{path}"),
            urljoin(base, f"/.well-known/openid-configuration{path}"),
            urljoin(base, f"{path}/.well-known/openid-configuration"),
        ]
    return [
        urljoin(base, "/.well-known/oauth-authorization-server"),
        urljoin(base, "/.well-known/openid-configuration"),
    ]


async def _fetch_metadata[ModelT: BaseModel](
    http: httpx.AsyncClient, url: str, model: type[ModelT]
) -> ModelT | None:
    """GET one metadata document: None if absent, `_NotMetadata` for a 200 that is not one."""
    response = await http.get(url, headers={"Accept": "application/json"})
    if response.status_code != 200:
        return None
    try:
        return model.model_validate(response.json())
    except ValueError as err:
        # A web app's catch-all page answers 200 text/html: that address has no document, and
        # the next one may. The caller names it if none has.
        raise _NotMetadata(url) from err


def _endpoints_are_public(metadata: AuthorizationServerMetadata) -> AuthorizationServerMetadata:
    """The endpoints daimon will fetch or redirect a browser to must be public https."""
    assert_public_https_url(metadata.authorization_endpoint, what="authorization_endpoint")
    assert_public_https_url(metadata.token_endpoint, what="token_endpoint")
    if metadata.registration_endpoint is not None:
        assert_public_https_url(metadata.registration_endpoint, what="registration_endpoint")
    return metadata


async def discover_authorization_server(
    http: httpx.AsyncClient, *, mcp_server_url: str, resource_metadata_url: str | None = None
) -> OAuthDiscovery:
    """Resolve the MCP URL to its authorization server's endpoints."""
    assert_public_https_url(mcp_server_url, what="connection URL")
    resource: ProtectedResourceMetadata | None = None
    not_documents: list[str] = []
    for url in protected_resource_urls(mcp_server_url, resource_metadata_url):
        try:
            resource = await _fetch_metadata(http, url, ProtectedResourceMetadata)
        except _NotMetadata:
            not_documents.append(url)
            continue
        if resource is not None:
            break
    # Without a resource document the 2025-03-26 spec's fallback applies: the
    # authorization server is assumed to live at the MCP server's origin.
    origin = urlparse(mcp_server_url)
    issuer_candidates = (
        resource.authorization_servers if resource else [f"{origin.scheme}://{origin.netloc}"]
    )
    tried: list[str] = []
    for issuer in issuer_candidates:
        try:
            assert_public_https_url(issuer, what="issuer")
        except McpUrlError:
            tried.append(f"{issuer} (not a public https issuer)")
            continue
        for url in authorization_server_urls(issuer):
            tried.append(url)
            try:
                metadata = await _fetch_metadata(http, url, AuthorizationServerMetadata)
            except _NotMetadata:
                tried[-1] = f"{url} (not a metadata document)"
                continue
            if metadata is not None and metadata.issuer.rstrip("/") != issuer.rstrip("/"):
                # RFC 8414 section 3.3: a document that names another issuer than the one
                # whose address it was read from MUST NOT be used. A slash at the end is no
                # other issuer: many servers write `https://host` as `https://host/`.
                tried[-1] = f"{url} (names another issuer)"
                continue
            if metadata is not None:
                return OAuthDiscovery(
                    resource=resource,
                    authorization_server=_endpoints_are_public(metadata),
                    authorization_server_url=issuer,
                )
    tried += [f"{url} (not a metadata document)" for url in not_documents]
    raise McpOAuthDiscoveryError(
        f"no OAuth authorization server metadata for {mcp_server_url} (tried {', '.join(tried)})"
    )


async def list_mcp_tools(mcp_server_url: str, bearer_token: str) -> frozenset[str]:
    """Read the caller's actual, paginated MCP catalogue without executing tools.

    The configured destination is the only authority; redirects are disabled.
    Both JSON and the protocol's SSE response form are accepted.
    """
    return (await list_mcp_tools_and_meta(mcp_server_url, bearer_token))[0]


async def list_mcp_tools_and_meta(
    mcp_server_url: str, bearer_token: str
) -> tuple[frozenset[str], dict[str, JsonValue]]:
    """`list_mcp_tools`, and what the list says beside its tools: its pages' `_meta`."""
    tools, meta = await _read_catalogue(mcp_server_url, bearer_token)
    return frozenset(cast(str, tool["name"]) for tool in tools), meta


async def read_mcp_catalogue(
    mcp_server_url: str, bearer_token: str | None
) -> tuple[dict[str, JsonValue], ...]:
    """Every tool definition the server lists, as sent: name, schema, annotations.

    Same protocol and limits as `list_mcp_tools`; `bearer_token=None` sends no
    `Authorization` header. Raises `ValueError` on any refusal or malformed page.
    """
    return (await _read_catalogue(mcp_server_url, bearer_token))[0]


async def _read_catalogue(
    mcp_server_url: str, bearer_token: str | None
) -> tuple[tuple[dict[str, JsonValue], ...], dict[str, JsonValue]]:
    assert_public_https_url(mcp_server_url, what="connection URL")
    if bearer_token is not None:
        headers = mcp_headers(bearer_token)
    else:
        headers = {
            "Accept": "application/json, text/event-stream",
            "MCP-Protocol-Version": PROTOCOL_VERSION,
        }
    try:
        async with httpx.AsyncClient(timeout=10.0, follow_redirects=False) as http:
            await open_mcp_session(http, mcp_server_url, headers)
            names: set[str] = set()
            listed: list[dict[str, JsonValue]] = []
            meta: dict[str, JsonValue] = {}
            cursor: str | None = None
            seen: set[str] = set()
            for page in range(100):
                result = await mcp_request(
                    http,
                    mcp_server_url,
                    headers,
                    {
                        "jsonrpc": "2.0",
                        "id": page + 2,
                        "method": "tools/list",
                        "params": {"cursor": cursor} if cursor else {},
                    },
                )
                tools = result.get("tools")
                if not isinstance(tools, list):
                    raise ValueError("invalid MCP tool catalogue")
                for tool in tools:
                    name = tool.get("name") if isinstance(tool, dict) else None
                    if not isinstance(name, str) or not name or name in names:
                        raise ValueError("invalid or duplicate MCP tool")
                    names.add(name)
                    listed.append(cast(dict[str, JsonValue], tool))
                if isinstance(said := result.get("_meta"), dict):
                    meta.update(said)
                following = result.get("nextCursor")
                if following is None:
                    return tuple(listed), meta
                if not isinstance(following, str) or not following or following in seen:
                    raise ValueError("invalid MCP catalogue cursor")
                seen.add(following)
                cursor = following
            raise ValueError("MCP catalogue exceeds page limit")
    except httpx.HTTPError:
        raise ValueError("MCP catalogue read failed") from None
