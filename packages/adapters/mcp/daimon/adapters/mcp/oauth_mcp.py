"""`/oauth/mcp/start` and `/oauth/mcp/callback`: the browser half of a sign-in to a connection.

A connection's card or page minted the flow row and handed the person a start link nobody else
saw. `start` opens it: discovery, a configured or dynamically registered client, then a redirect
to the authorization server. `callback` spends the flow (the atomic consume is the replay gate),
exchanges the code, stores the person's grant and settles the card where there is one. Pages are
static copy; nothing from the request or an upstream error body is interpolated into HTML.
"""

from __future__ import annotations

import html
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Literal

import httpx
import structlog
from cryptography.fernet import MultiFernet
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.discord._credential_button import (
    edit_card_state as edit_discord_card_state,
)
from daimon.adapters.mcp.tools.slack._credential_button import (
    edit_card_state_for_tenant as edit_slack_card_state,
)
from daimon.adapters.mcp.tools.teams._send import edit_teams_card_state
from daimon.adapters.mcp.web_icons import icon
from daimon.adapters.mcp.web_shell import render_page
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.connections import connect
from daimon.core.connections import sign_in as connection_sign_in
from daimon.core.connections.connect_card import CONNECT_KINDS
from daimon.core.errors import DaimonError
from daimon.core.mcp_oauth import (
    McpOAuthClientConfigError,
    McpOAuthTokenRefusedError,
    flow_uses_configured_client,
    prepare_authorization,
)
from daimon.core.posted_controls import CardState, RefusalReason
from daimon.core.stores import credential_requests as requests_store
from daimon.core.stores import mcp_oauth_flows as flows_store
from daimon.core.stores.domain import CredentialRequestRow, McpOAuthFlowRow
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response

log = structlog.get_logger(__name__)

Handler = Callable[[Request], Awaitable[Response]]
HttpClientFactory = Callable[[], httpx.AsyncClient]

_ErrorKind = Literal[
    "expired",
    "retired",
    "discovery_failed",
    "exchange_failed",
    "declined",
    "client_misconfigured",
    "connection_gone",
]
_ERROR_COPY: dict[_ErrorKind, tuple[str, str, int]] = {
    "expired": (
        "This sign-in link has expired",
        "Ask Daimon to connect the server again and use the new link within ten minutes.",
        400,
    ),
    "retired": (
        "This sign-in link is no longer used",
        "Nothing was connected. Ask Daimon to add the server as a connection, then sign in to it.",
        200,
    ),
    "discovery_failed": (
        "That server does not offer sign-in daimon can drive",
        "It published no OAuth metadata or refused to register daimon as a client. "
        "If it accepts a key instead, ask Daimon to connect it again and give the key.",
        502,
    ),
    "exchange_failed": (
        "Sign-in did not complete",
        "The server refused the sign-in result. Ask Daimon to connect it again.",
        502,
    ),
    "declined": (
        "Sign-in was cancelled",
        "Nothing was connected. Ask Daimon again whenever you want to connect it.",
        200,
    ),
    "client_misconfigured": (
        "Sign-in to this server is not set up correctly",
        "Daimon's sign-in with this server was refused or does not fit it, so nothing was "
        "connected. Ask the operator to check it; signing in again will not help until it "
        "is fixed.",
        502,
    ),
    "connection_gone": (
        "Nothing was signed in",
        "This connection was removed or changed while you were signing in, so nothing was "
        "saved. Ask for a new sign-in link.",
        200,
    ),
}


# Errors that blame a configured client rather than the person or the code:
# a wrong or rotated secret, an app the server does not know, a bad redirect
# URI or scope. Retrying cannot fix them, so the page sends the person to the
# operator. Dynamically registered clients keep their old pages.
_CLIENT_TOKEN_ERRORS = frozenset({"invalid_client", "unauthorized_client"})
_PERSON_AUTHORIZE_ERRORS = frozenset({"access_denied"})


def _error_page(kind: _ErrorKind) -> HTMLResponse:
    return _refusal_page(*_ERROR_COPY[kind])


def _refusal_page(headline: str, body_text: str, status: int) -> HTMLResponse:
    body = (
        f'<div class="gh-status-icon">{icon("triangle-alert")}</div>'
        f"<h1>{html.escape(headline, quote=False)}</h1><p>{html.escape(body_text, quote=False)}</p>"
    )
    return render_page(
        title=headline, context="Connection", error=True, body_html=body, status=status
    )


def _signed_in_page(*, name: str, back: str) -> HTMLResponse:
    body = (
        f'<div class="gh-status-icon">{icon("circle-check")}</div>'
        f"<h1>Signed in to {html.escape(name, quote=False)}</h1>"
        f"<p>You can close this page and {back}.</p>"
    )
    return render_page(title=f"Signed in to {name}", context="Connection", body_html=body)


def build_oauth_mcp_routes(
    *,
    runtime: McpRuntime,
    fernet: MultiFernet,
    http_client_factory: HttpClientFactory,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> tuple[Handler, Handler]:
    """Return `(start_handler, callback_handler)` bound to this deployment."""
    clients = runtime.settings.mcp_oauth.clients

    async def _connection_request(flow: McpOAuthFlowRow) -> CredentialRequestRow | None:
        """The request that began the flow. None for a link made while a server still went on an
        agent itself."""
        async with runtime.session_factory() as session:
            row = await requests_store.peek_credential_request(session, token=flow.request_token)
        return row if connection_sign_in.is_connection_flow(row, flow) else None

    async def start_handler(request: Request) -> Response:
        state = request.query_params.get("state", "")
        async with runtime.session_factory() as session:
            flow = await flows_store.get_flow(session, state=state) if state else None
        if flow is None or flow.used_at is not None or flow.expires_at <= now():
            return _error_page("expired")
        if await _connection_request(flow) is None:
            return _error_page("retired")
        try:
            async with (
                http_client_factory() as http,
                runtime.session_factory() as session,
                session.begin(),
            ):
                prepared = await prepare_authorization(
                    session, http, flow=flow, fernet=fernet, clients=clients
                )
        except (DaimonError, httpx.HTTPError) as err:
            # Boundary: the browser needs an answer and the diagnostic belongs
            # in the operator log, not the page.
            log.warning(
                "mcp_oauth.start_failed",
                mcp_server_url=flow.mcp_server_url,
                err_type=type(err).__name__,
                error=str(err)[:300],
                causes=backend_refusal_causes(err),
            )
            if isinstance(err, McpOAuthClientConfigError):
                return _error_page("client_misconfigured")
            return _error_page("discovery_failed")
        if prepared is None:
            return _error_page("expired")
        log.info("mcp_oauth.authorization_started", mcp_server_url=flow.mcp_server_url)
        return RedirectResponse(prepared.authorize_url, status_code=302)

    async def callback_handler(request: Request) -> Response:
        state = request.query_params.get("state", "")
        code = request.query_params.get("code", "")
        moment = now()
        async with runtime.session_factory() as session, session.begin():
            flow = (
                await flows_store.consume_flow(session, state=state, now=moment) if state else None
            )
        if flow is None:
            return _error_page("expired")
        request_row = await _connection_request(flow)
        if request_row is None:
            return _error_page("retired")
        # A sign-in begun on the connection's page has no card to settle.
        card = request_row if request_row.kind in CONNECT_KINDS else None
        configured = flow_uses_configured_client(clients, flow)
        authorize_error = request.query_params.get("error", "")
        if authorize_error or not code:
            log.info(
                "mcp_oauth.authorization_declined",
                mcp_server_url=flow.mcp_server_url,
                error=authorize_error[:80],
                error_description=request.query_params.get("error_description", "")[:300],
                configured_client=configured,
            )
            await _settle(card, outcome="declined")
            if configured and authorize_error and authorize_error not in _PERSON_AUTHORIZE_ERRORS:
                return _error_page("client_misconfigured")
            return _error_page("declined")
        try:
            async with http_client_factory() as http:
                if card is not None:
                    assert runtime.connections is not None, "its card was posted with them"
                    step = await connect.signed_in(
                        runtime.connections,
                        http,
                        flow=flow,
                        row=card,
                        code=code,
                        configured_client=configured,
                    )
                    if step.row is not None:
                        await _draw(step.row, state=step.state)
                    if step.kind == "refused":
                        return _refusal_page("Nothing was connected", step.text, 200)
                    return _signed_in_page(name=card.target, back="go back to your chat")
                connection = await connection_sign_in.complete(
                    http,
                    flow=flow,
                    code=code,
                    fernet=fernet,
                    now=moment,
                    session_factory=runtime.session_factory,
                    configured_client=configured,
                )
                return _signed_in_page(name=connection.name, back="use it again")
        except connection_sign_in.ConnectionSignInRefusedError:
            await _settle(card, outcome="declined")
            return _error_page("connection_gone")
        except (DaimonError, httpx.HTTPError) as err:
            log.warning(
                "mcp_oauth.callback_failed",
                mcp_server_url=flow.mcp_server_url,
                err_type=type(err).__name__,
                error=str(err)[:300],
                configured_client=configured,
                causes=backend_refusal_causes(err),
            )
            await _settle(card, outcome="write_failed")
            if (
                configured
                and isinstance(err, McpOAuthTokenRefusedError)
                and err.error_code in _CLIENT_TOKEN_ERRORS
            ):
                return _error_page("client_misconfigured")
            return _error_page("exchange_failed")

    async def _settle(
        row: CredentialRequestRow | None, *, outcome: Literal["write_failed", "declined"]
    ) -> None:
        """Record that the card's sign-in did not finish, and say so on it. Never raises."""
        if row is None:
            return
        try:
            async with runtime.session_factory() as session, session.begin():
                await requests_store.set_credential_request_outcome(
                    session, token=row.token, outcome=outcome
                )
            refusal = "sign_in_declined" if outcome == "declined" else None
            await _draw(row, state="refused", refusal=refusal)
        except Exception as err:
            log.warning(
                "mcp_oauth.settle_failed",
                err_type=type(err).__name__,
                outcome=outcome,
                error=str(err)[:200],
            )

    async def _draw(
        row: CredentialRequestRow,
        *,
        state: CardState,
        refusal: RefusalReason | None = None,
    ) -> None:
        """Put the card in this state, where a chat shows it. Never raises."""
        edit = {"slack": edit_slack_card_state, "teams": edit_teams_card_state}.get(
            row.platform or "", edit_discord_card_state
        )
        await edit(runtime, row=row, state=state, refusal=refusal)

    return start_handler, callback_handler
