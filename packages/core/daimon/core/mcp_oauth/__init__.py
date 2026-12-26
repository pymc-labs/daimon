"""Authorization-code flow for MCP servers that only accept OAuth (Notion, Slack, …).

The browser half: discovery, dynamic client registration, PKCE and the code exchange. Grants
are per person: each member connects their own account, and `connector_tokens` holds and
refreshes what they got.

`models` and `flow.build_authorization_url` are pure; `discovery` and `flow`'s HTTP calls are
the shell, with the `httpx.AsyncClient` injected.
"""

from daimon.core.mcp_oauth.discovery import (
    McpProbe,
    OAuthDiscovery,
    discover_authorization_server,
    probe_mcp_server,
)
from daimon.core.mcp_oauth.flow import (
    McpOAuthIncompleteFlowError,
    McpOAuthTokenRefusedError,
    Pkce,
    build_authorization_url,
    exchange_authorization_code,
    generate_pkce,
    register_client,
    registered_client,
)
from daimon.core.mcp_oauth.handshake import (
    FLOW_TTL,
    INVITE_BUTTON_LABEL,
    McpOAuthClientConfigError,
    PreparedAuthorization,
    begin_mcp_oauth_flow,
    callback_url,
    discovered_issuer,
    flow_uses_configured_client,
    prepare_authorization,
    sign_in_host,
    start_url,
)
from daimon.core.mcp_oauth.models import (
    AuthorizationServerMetadata,
    ClientRegistration,
    ProtectedResourceMetadata,
    TokenResponse,
)
from daimon.core.mcp_oauth.urls import McpUrlError, assert_public_host, assert_public_https_url

__all__ = [
    "FLOW_TTL",
    "INVITE_BUTTON_LABEL",
    "AuthorizationServerMetadata",
    "ClientRegistration",
    "McpOAuthClientConfigError",
    "McpOAuthIncompleteFlowError",
    "McpOAuthTokenRefusedError",
    "McpProbe",
    "McpUrlError",
    "OAuthDiscovery",
    "Pkce",
    "PreparedAuthorization",
    "ProtectedResourceMetadata",
    "TokenResponse",
    "assert_public_host",
    "assert_public_https_url",
    "begin_mcp_oauth_flow",
    "build_authorization_url",
    "callback_url",
    "discover_authorization_server",
    "discovered_issuer",
    "exchange_authorization_code",
    "flow_uses_configured_client",
    "generate_pkce",
    "prepare_authorization",
    "probe_mcp_server",
    "register_client",
    "registered_client",
    "sign_in_host",
    "start_url",
]
