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
import functools
import uuid
from collections.abc import Awaitable, Callable
from urllib.parse import urlsplit

import httpx
import structlog
from cryptography.fernet import MultiFernet
from daimon.core.github_credentials import decrypt_token, encrypt_token
from daimon.core.mcp_oauth.flow import (
    McpOAuthFlowError,
    McpOAuthTokenRefusedError,
    refresh_access_token,
)
from daimon.core.mcp_oauth.models import ClientRegistration, TokenResponse
from daimon.core.mcp_server_url import same_mcp_url
from daimon.core.session_exit import finish_door_recovery, is_protected
from daimon.core.stores import agent_mcp_credentials as agent_tokens_store
from daimon.core.stores import connector_tokens as store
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
) -> str | None:
    """The bearer token for this turn, refreshed first when near expiry; None to reconnect.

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
                fernet=fernet,
                clock=clock,
                http_factory=http_factory,
                sleep=sleep,
            )
        except ConnectorReconnectRequiredError:
            return None
        except (McpOAuthFlowError, httpx.HTTPError):
            # A transient failure: a token that has not expired yet still works.
            if row.expires_at <= clock():
                raise
    return decrypt_token(fernet, row.access_token_encrypted)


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
) -> ConnectorTokenRow:
    """Refresh one Daimon-owned grant; concurrent callers share one token call.

    Raises `ConnectorReconnectRequiredError` when the grant is gone, has no
    refresh token, or the server answers `invalid_grant` (the row is deleted).
    """
    async with session_factory() as session:
        row = await store.get_connector_token_by_id(session, tenant_id=tenant_id, token_id=token_id)
    if row is None or row.refresh_owner != "daimon" or row.refresh_token_encrypted is None:
        raise ConnectorReconnectRequiredError("the connector grant cannot be refreshed")
    now = clock()
    read_at = row.updated_at

    async def take_claim(session: AsyncSession) -> ConnectorTokenRow | None:
        return await store.claim_refresh(
            session,
            tenant_id=tenant_id,
            token_id=token_id,
            read_at=read_at,
            stale_before=now - REFRESH_LEASE,
            now=now,
        )

    claim: ConnectorTokenRow | None = None
    if is_protected(session_factory):
        try:
            async with session_factory() as session, session.begin():
                claim = await take_claim(session)
        except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
            if claim is not None:
                await finish_door_recovery(
                    session_factory,
                    functools.partial(
                        _release_interrupted_claim, session_factory, claim, clock=clock
                    ),
                )
            raise
    else:
        async with session_factory() as session, session.begin():
            claim = await take_claim(session)

    if claim is None:
        return await _await_other_refresh(
            session_factory, row, tenant_id=tenant_id, clock=clock, sleep=sleep, wait_s=wait_s
        )
    held = claim

    async def delete_refused() -> None:
        async with session_factory() as session, session.begin():
            await store.delete_connector_token(
                session,
                tenant_id=tenant_id,
                token_id=token_id,
                read_at=held.updated_at,
            )

    async def release_claim() -> None:
        await _release(session_factory, held, clock=clock)

    async def finish_claim(action: Callable[[], Awaitable[None]]) -> None:
        async def perform() -> None:
            try:
                await action()
            except Exception as error:
                _log.warning(
                    "connector_token.refresh_failed",
                    token_id=str(held.id),
                    error_type=type(error).__name__,
                )

        await finish_door_recovery(session_factory, perform)

    try:
        tokens = await _request_refresh(held, fernet=fernet, http_factory=http_factory)
    except McpOAuthTokenRefusedError as err:
        if err.error_code == "invalid_grant":
            if is_protected(session_factory):
                await finish_claim(delete_refused)
            else:
                await delete_refused()
            raise ConnectorReconnectRequiredError("the server refused the grant") from err

        if is_protected(session_factory):
            await finish_claim(release_claim)
        else:
            await release_claim()
        raise
    except BaseException:
        if is_protected(session_factory):
            await finish_claim(release_claim)
        else:
            await release_claim()
        raise
    assert held.refresh_token_encrypted is not None  # checked on the row it claimed
    now = clock()

    async def replace_token(session: AsyncSession) -> ConnectorTokenRow | None:
        assert held.refresh_token_encrypted is not None
        return await store.update_refreshed_token(
            session,
            tenant_id=tenant_id,
            token_id=token_id,
            read_at=held.updated_at,
            access_token_encrypted=encrypt_token(fernet, tokens.access_token),
            refresh_token_encrypted=(
                encrypt_token(fernet, tokens.refresh_token)
                if tokens.refresh_token
                else held.refresh_token_encrypted
            ),
            scope=tokens.scope or held.scope,
            expires_at=_expiry(tokens, now),
            now=now,
        )

    written: ConnectorTokenRow | None = None
    if is_protected(session_factory):
        try:
            async with session_factory() as session, session.begin():
                written = await replace_token(session)
                if written is None:
                    claim = None
                    written = await store.get_connector_token_by_id(
                        session, tenant_id=tenant_id, token_id=token_id
                    )
        except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
            if claim is not None and written is None:
                await finish_claim(release_claim)
            raise
    else:
        async with session_factory() as session, session.begin():
            written = await replace_token(session)
            if written is None:
                written = await store.get_connector_token_by_id(
                    session, tenant_id=tenant_id, token_id=token_id
                )

    if written is None:
        raise ConnectorReconnectRequiredError("the connector grant was removed")
    return written


async def _release_interrupted_claim(
    session_factory: async_sessionmaker[AsyncSession], claim: ConnectorTokenRow, *, clock: Clock
) -> None:
    try:
        await _release(session_factory, claim, clock=clock)
    except Exception as error:
        _log.warning(
            "connector_token.refresh_failed",
            token_id=str(claim.id),
            error_type=type(error).__name__,
        )


async def _release(
    session_factory: async_sessionmaker[AsyncSession], claim: ConnectorTokenRow, *, clock: Clock
) -> None:
    async with session_factory() as session, session.begin():
        await store.release_refresh(
            session,
            tenant_id=claim.tenant_id,
            token_id=claim.id,
            read_at=claim.updated_at,
            now=clock(),
        )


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
    async with http_factory() as http:
        tokens = await refresh_access_token(
            http,
            token_endpoint=row.token_endpoint,
            refresh_token=decrypt_token(fernet, row.refresh_token_encrypted),
            client=client,
            scope=row.scope,
            resource=row.resource,
        )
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
    """Wait for the refresher holding the claim, then use its row."""
    deadline = clock() + dt.timedelta(seconds=wait_s)
    while clock() < deadline:
        async with session_factory() as session:
            current = await store.get_connector_token_by_id(
                session, tenant_id=tenant_id, token_id=row.id
            )
        if current is None:
            raise ConnectorReconnectRequiredError("the connector grant was removed")
        if current.refresh_started_at is None and current.updated_at != row.updated_at:
            return current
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
    "store_connector_grant",
]
