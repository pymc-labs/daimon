"""OAuth connector tokens Daimon holds and refreshes, on every backend.

Daimon is each grant's one refresh owner, in the `connector_tokens` table. A
Managed Agents turn gets a copy of the fresh access token in the caller's vault
(`agent_mcp_credentials.mirror_stored_credentials`), with no refresh token, so
Anthropic never spends it; every other backend calls the connector through
Daimon's relay. A backend switch therefore keeps the grant working.

A refresh claims the row first (a compare-and-set, no lock held over HTTP), so
concurrent turns spend a rotating refresh token once; the others wait for the
winner's row. The refresh asks for the stored scope only, sends the stored
`resource`, and refuses an answer that widens the scope. Every token-endpoint
call goes through `pinned_http_client`.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import uuid
from collections.abc import Awaitable, Callable, Sequence
from urllib.parse import urlsplit

import httpx
import structlog
from cryptography.fernet import MultiFernet
from daimon.core.config import McpOAuthClientSettings
from daimon.core.github_credentials import decrypt_token, encrypt_token
from daimon.core.mcp_oauth.flow import (
    McpOAuthFlowError,
    McpOAuthTokenRefusedError,
    refresh_access_token,
)
from daimon.core.mcp_oauth.models import ClientRegistration, TokenResponse
from daimon.core.mcp_server_url import canonical_mcp_url, same_mcp_url
from daimon.core.stores import agent_mcp_credentials as agent_tokens_store
from daimon.core.stores import connector_tokens as store
from daimon.core.stores import credential_requests
from daimon.core.stores import mcp_oauth_flows as flows_store
from daimon.core.stores.domain import ConnectorTokenRow, McpOAuthFlowRow
from daimon.core.turn.ceiling import LONGEST_TURN_CEILING_S
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)

REFRESH_LEASE = dt.timedelta(seconds=60)
"""A claim older than this belongs to a refresher that died; another may take it."""
REFRESH_EARLY = dt.timedelta(seconds=60)
"""Refresh a token this close to expiry before handing it to a turn."""
VAULT_REFRESH_EARLY = dt.timedelta(seconds=LONGEST_TURN_CEILING_S) + dt.timedelta(minutes=5)
"""A vault copy is not refreshed mid-turn, so it must outlive the longest turn, with margin."""
_WAIT_STEP_S = 0.2
_CANCEL_REFRESH_WAIT_S = 2.0  # Below the turn cleanup budget.
_PENDING_EXCHANGES: set[asyncio.Task[ConnectorTokenRow]] = set()

Clock = Callable[[], dt.datetime]
Sleep = Callable[[float], Awaitable[None]]
HttpFactory = Callable[[], httpx.AsyncClient]


class ConnectorReconnectRequiredError(McpOAuthFlowError):
    """The grant is gone or refused; the person must sign in again."""


class ConnectorScopeWidenedError(McpOAuthFlowError):
    """The token endpoint answered a refresh with more scope than was granted."""


class ConnectorResourceRefusedError(McpOAuthFlowError):
    """The grant's `resource` is not on the MCP server's own origin."""


def _origin(url: str) -> tuple[str, str, int | None]:
    parts = urlsplit(url)
    return parts.scheme.lower(), (parts.hostname or "").lower(), parts.port


async def store_connector_grant(
    session: AsyncSession,
    *,
    flow: McpOAuthFlowRow,
    tokens: TokenResponse,
    client: ClientRegistration,
    fernet: MultiFernet,
    now: dt.datetime,
) -> ConnectorTokenRow:
    """Store a finished sign-in as the requester's own Daimon-refreshed token."""
    if flow.token_endpoint is None:
        raise McpOAuthFlowError("a connector grant needs the flow's token endpoint")
    if flow.resource is not None and _origin(flow.resource) != _origin(flow.mcp_server_url):
        raise ConnectorResourceRefusedError("the grant's resource is not the MCP server")
    return await store.upsert_connector_token(
        session,
        tenant_id=flow.tenant_id,
        account_id=flow.account_id,
        agent_id=flow.agent_id,
        server_url=flow.mcp_server_url,
        access_token_encrypted=encrypt_token(fernet, tokens.access_token),
        refresh_token_encrypted=(
            encrypt_token(fernet, tokens.refresh_token) if tokens.refresh_token else None
        ),
        token_endpoint=flow.token_endpoint,
        client_id=client.client_id,
        client_secret_encrypted=(
            encrypt_token(fernet, client.client_secret) if client.client_secret else None
        ),
        token_endpoint_auth_method=client.token_endpoint_auth_method,
        scope=tokens.scope,
        resource=flow.resource,
        expires_at=_expiry(tokens, now),
        refresh_owner="daimon",
        now=now,
    )


def _expiry(tokens: TokenResponse, now: dt.datetime) -> dt.datetime | None:
    return None if tokens.expires_in is None else now + dt.timedelta(seconds=tokens.expires_in)


async def connector_token_for_turn(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    server_url: str,
    requester_account_id: uuid.UUID | None,
    hide_personal: bool,
) -> ConnectorTokenRow | None:
    """The token a turn may use: the requester's own, else the agent-wide one.

    `hide_personal` (the turn's `hide_personal_for` is set: a shared or public
    place) never yields a personal token. MA-owned rows are never returned.
    """
    async with session_factory() as session:
        if requester_account_id is not None and not hide_personal:
            row = await store.get_connector_token(
                session,
                tenant_id=tenant_id,
                account_id=requester_account_id,
                agent_id=agent_id,
                server_url=server_url,
            )
            if row is not None and row.refresh_owner == "daimon":
                return row
        row = await store.get_connector_token(
            session, tenant_id=tenant_id, account_id=None, agent_id=agent_id, server_url=server_url
        )
    return row if row is not None and row.refresh_owner == "daimon" else None


async def connector_access_token(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    server_url: str,
    requester_account_id: uuid.UUID | None,
    hide_personal: bool,
    fernet: MultiFernet,
    clock: Clock = lambda: dt.datetime.now(dt.UTC),
    http_factory: HttpFactory | None = None,
    sleep: Sleep = asyncio.sleep,
    clients: Sequence[McpOAuthClientSettings] | None = None,
) -> str | None:
    """The bearer token for this turn, refreshed first when near expiry; None without one
    (`server_needs_sign_in` says whether that means a reconnect).

    With no OAuth grant, the agent's stored bearer for the server
    (`agent_mcp_credentials`, the token form) serves it: it is agent-wide, as in
    every caller's Managed Agents vault, so a shared thread gets it too.
    """
    row = await connector_token_for_turn(
        session_factory,
        tenant_id=tenant_id,
        agent_id=agent_id,
        server_url=server_url,
        requester_account_id=requester_account_id,
        hide_personal=hide_personal,
    )
    if row is None:
        async with session_factory() as session:
            stored = await agent_tokens_store.list_credentials(
                session, tenant_id=tenant_id, agent_id=agent_id
            )
        bearer = next((c for c in stored if same_mcp_url(c.mcp_server_url, server_url)), None)
        return None if bearer is None else decrypt_token(fernet, bearer.encrypted_token)
    if row.expires_at is not None and row.expires_at - clock() <= REFRESH_EARLY:
        try:
            row = await refresh_connector_token(
                session_factory,
                tenant_id=tenant_id,
                token_id=row.id,
                refresh_early=REFRESH_EARLY,
                fernet=fernet,
                clock=clock,
                http_factory=http_factory,
                sleep=sleep,
                clients=clients,
            )
        except ConnectorReconnectRequiredError:
            return None
        except (McpOAuthFlowError, httpx.HTTPError):
            # A transient failure: a token that has not expired yet still works.
            if row.expires_at <= clock():
                raise
    return decrypt_token(fernet, row.access_token_encrypted)


async def server_needs_sign_in(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    server_url: str,
    clients: Sequence[McpOAuthClientSettings],
) -> bool:
    """Whether the server is known to take a sign-in or a key, for a turn that has none.

    A finished sign-in by anyone in the tenant says so, as on Claude (`mcp_personal_servers`);
    so do the operator's own OAuth `clients` (`DAIMON_MCP_OAUTH__CLIENTS`) and this agent's
    shared key, stored or removed.
    """
    url = canonical_mcp_url(server_url)
    if any(url in client.mcp_servers for client in clients):
        return True
    async with session_factory() as session:
        if await flows_store.list_completed_grants(
            session, tenant_id=tenant_id, server_urls=[server_url]
        ):
            return True
        keys = await agent_tokens_store.list_credential_revisions(
            session, tenant_id=tenant_id, agent_id=agent_id
        )
        sent = await credential_requests.list_saved_key_urls(
            session, tenant_id=tenant_id, agent_id=agent_id
        )
    return url in {canonical_mcp_url(key) for key in (*sent, *(url for _, url, _ in keys))}


async def refresh_due_grants(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
    fernet: MultiFernet,
    clock: Clock = lambda: dt.datetime.now(dt.UTC),
    http_factory: HttpFactory | None = None,
) -> None:
    """Refresh this person's grants on the agent that expire within `VAULT_REFRESH_EARLY`.

    Run before a vault mirror. A refused grant is deleted (the next turn shows
    Reconnect); a transient failure leaves the current token, logged, so one
    slow token endpoint never fails the whole turn.
    """
    async with session_factory() as session:
        rows = await store.list_connector_tokens(
            session, tenant_id=tenant_id, agent_id=agent_id, account_id=account_id
        )
    for row in rows:
        if row.expires_at is None or row.expires_at - clock() > VAULT_REFRESH_EARLY:
            continue
        try:
            await refresh_connector_token(
                session_factory,
                tenant_id=tenant_id,
                token_id=row.id,
                refresh_early=VAULT_REFRESH_EARLY,
                fernet=fernet,
                clock=clock,
                http_factory=http_factory,
            )
        except (McpOAuthFlowError, httpx.HTTPError) as err:
            _log.warning(
                "connector_token.refresh_failed",
                token_id=str(row.id),
                error_type=type(err).__name__,
            )


async def refresh_connector_token(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    token_id: uuid.UUID,
    fernet: MultiFernet,
    clock: Clock = lambda: dt.datetime.now(dt.UTC),
    http_factory: HttpFactory | None = None,
    sleep: Sleep = asyncio.sleep,
    wait_s: float = 30.0,
    refresh_early: dt.timedelta | None = None,
    clients: Sequence[McpOAuthClientSettings] | None = None,
) -> ConnectorTokenRow:
    """Refresh one Daimon-owned grant; concurrent callers share one token call.

    Raises `ConnectorReconnectRequiredError` when the grant is gone, has no
    refresh token, or the server answers `invalid_grant` (the row is deleted), or
    `invalid_client` or `unauthorized_client` for a client Daimon registered itself: a new
    sign-in registers anew. The operator's own `clients` are not Daimon's to replace, so without
    them (None) such a grant stays.
    """
    async with session_factory() as session:
        row = await store.get_connector_token_by_id(session, tenant_id=tenant_id, token_id=token_id)
    if row is None or row.refresh_owner != "daimon":
        raise ConnectorReconnectRequiredError("the connector grant cannot be refreshed")
    now = clock()
    if refresh_early is not None and (
        row.expires_at is None or row.expires_at - now > refresh_early
    ):
        return row
    if row.refresh_token_encrypted is None:
        raise ConnectorReconnectRequiredError("the connector grant cannot be refreshed")
    async with session_factory() as session, session.begin():
        claim = await store.claim_refresh(
            session,
            tenant_id=tenant_id,
            token_id=token_id,
            read_at=row.updated_at,
            stale_before=now - REFRESH_LEASE,
            now=now,
        )
    if claim is None:
        return await _await_other_refresh(
            session_factory, row, tenant_id=tenant_id, clock=clock, sleep=sleep, wait_s=wait_s
        )
    exchange = asyncio.create_task(
        _exchange_refresh(
            session_factory,
            claim,
            fernet=fernet,
            http_factory=http_factory,
            clock=clock,
            clients=clients,
        )
    )
    _PENDING_EXCHANGES.add(exchange)
    exchange.add_done_callback(_PENDING_EXCHANGES.discard)
    try:
        return await asyncio.shield(exchange)
    except asyncio.CancelledError:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _CANCEL_REFRESH_WAIT_S
        while not exchange.done() and (remaining := deadline - loop.time()) > 0:
            try:
                await asyncio.wait({exchange}, timeout=remaining)
            except asyncio.CancelledError:
                continue
        if not exchange.done():
            exchange.add_done_callback(_observe_cancelled_exchange)
        elif not exchange.cancelled():
            exchange.exception()
        raise


def _observe_cancelled_exchange(exchange: asyncio.Task[ConnectorTokenRow]) -> None:
    if not exchange.cancelled() and (error := exchange.exception()) is not None:
        _log.warning("connector_token.cancelled_exchange_failed", error_type=type(error).__name__)


async def _exchange_refresh(
    session_factory: async_sessionmaker[AsyncSession],
    claim: ConnectorTokenRow,
    *,
    fernet: MultiFernet,
    http_factory: HttpFactory | None,
    clock: Clock,
    clients: Sequence[McpOAuthClientSettings] | None,
) -> ConnectorTokenRow:
    tenant_id, token_id = claim.tenant_id, claim.id
    try:
        tokens = await _request_refresh(claim, fernet=fernet, http_factory=http_factory)
        now = clock()

        assert claim.refresh_token_encrypted is not None  # checked on the row it claimed
        async with session_factory() as session, session.begin():
            written = await store.update_refreshed_token(
                session,
                tenant_id=tenant_id,
                token_id=token_id,
                read_at=claim.updated_at,
                access_token_encrypted=encrypt_token(fernet, tokens.access_token),
                refresh_token_encrypted=(
                    encrypt_token(fernet, tokens.refresh_token)
                    if tokens.refresh_token
                    else claim.refresh_token_encrypted
                ),
                scope=tokens.scope or claim.scope,
                expires_at=_expiry(tokens, now),
                now=now,
            )
            if written is None:  # a reconnect or disconnect landed meanwhile; it wins
                written = await store.get_connector_token_by_id(
                    session, tenant_id=tenant_id, token_id=token_id
                )
        if written is None:
            raise ConnectorReconnectRequiredError("the connector grant was removed")
        return written
    except McpOAuthTokenRefusedError as err:
        if not _dead_grant(err.error_code, claim, clients):
            await _release(session_factory, claim, clock=clock)
            raise
        async with session_factory() as session, session.begin():
            await store.delete_connector_token(
                session, tenant_id=tenant_id, token_id=token_id, read_at=claim.updated_at
            )
        raise ConnectorReconnectRequiredError("the server refused the grant") from err
    except BaseException:
        await _release(session_factory, claim, clock=clock)
        raise


def _dead_grant(
    error_code: str | None,
    row: ConnectorTokenRow,
    clients: Sequence[McpOAuthClientSettings] | None,
) -> bool:
    """Whether a refused refresh means the grant can only be made again: the server forgot the
    grant, or the client Daimon registered for it."""
    if error_code == "invalid_grant":
        return True
    if clients is None:
        return False
    server = canonical_mcp_url(row.server_url)
    operators = any(c.client_id == row.client_id and server in c.mcp_servers for c in clients)
    return error_code in ("invalid_client", "unauthorized_client") and not operators


async def _release(
    session_factory: async_sessionmaker[AsyncSession], claim: ConnectorTokenRow, *, clock: Clock
) -> None:
    try:
        async with session_factory() as session, session.begin():
            await store.release_refresh(
                session,
                tenant_id=claim.tenant_id,
                token_id=claim.id,
                read_at=claim.updated_at,
                now=clock(),
            )
    except Exception as error:
        _log.warning("connector_token.release_failed", error_type=type(error).__name__)


async def _request_refresh(
    row: ConnectorTokenRow, *, fernet: MultiFernet, http_factory: HttpFactory | None
) -> TokenResponse:
    assert row.refresh_token_encrypted is not None
    if http_factory is None:
        # Imported here: mcp_tool_call reaches back into this package.
        from daimon.core.mcp_tool_call import pinned_http_client

        http_factory = pinned_http_client
    client = ClientRegistration(
        client_id=row.client_id,
        client_secret=(
            decrypt_token(fernet, row.client_secret_encrypted)
            if row.client_secret_encrypted is not None
            else None
        ),
        token_endpoint_auth_method=row.token_endpoint_auth_method,
    )
    tokens: TokenResponse | None = None
    try:
        async with http_factory() as http:
            tokens = await refresh_access_token(
                http,
                token_endpoint=row.token_endpoint,
                refresh_token=decrypt_token(fernet, row.refresh_token_encrypted),
                client=client,
                scope=row.scope,
                resource=row.resource,
            )
    except httpx.HTTPError as error:
        if tokens is None:
            raise
        _log.warning("connector_token.http_close_failed", error_type=type(error).__name__)
    if tokens.scope is not None and row.scope is not None:
        granted = {*row.scope.split(), "offline_access"}
        if not set(tokens.scope.split()) <= granted:
            raise ConnectorScopeWidenedError("the refresh returned more scope than was granted")
    return tokens


async def _await_other_refresh(
    session_factory: async_sessionmaker[AsyncSession],
    row: ConnectorTokenRow,
    *,
    tenant_id: uuid.UUID,
    clock: Clock,
    sleep: Sleep,
    wait_s: float,
) -> ConnectorTokenRow:
    """Wait for the claim holder to store a fresh access token."""
    initial_access_token = row.access_token_encrypted
    deadline = clock() + dt.timedelta(seconds=wait_s)
    while clock() < deadline:
        async with session_factory() as session:
            current = await store.get_connector_token_by_id(
                session, tenant_id=tenant_id, token_id=row.id
            )
        if current is None:
            raise ConnectorReconnectRequiredError("the connector grant was removed")
        if current.refresh_started_at is None:
            if current.access_token_encrypted != initial_access_token:
                return current
            raise McpOAuthFlowError("another refresh of this connector failed")
        await sleep(_WAIT_STEP_S)
    raise McpOAuthFlowError("another refresh of this connector is still running")


__all__ = [
    "REFRESH_EARLY",
    "REFRESH_LEASE",
    "VAULT_REFRESH_EARLY",
    "ConnectorReconnectRequiredError",
    "ConnectorResourceRefusedError",
    "ConnectorScopeWidenedError",
    "connector_access_token",
    "connector_token_for_turn",
    "refresh_connector_token",
    "refresh_due_grants",
    "server_needs_sign_in",
    "store_connector_grant",
]
