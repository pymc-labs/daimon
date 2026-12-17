"""Open a session to a connection's server for one person, by the connection's sign-in kind.

This only dials. Whether the person may reach the connection or call a tool is decided before
(`decide`), and this never decides it again, except that a connection of another workspace is
never dialled.

| Sign-in | Address | Credential |
| --- | --- | --- |
| none | the connection's, public https, pinned | none |
| key | the connection's, public https, pinned | the connection's key |
| person | the connection's, public https, pinned | this person's own token for this connection |
| signed | the operator entry's | a token signed for this person, fresh per request |
| door | the operator entry's, through `PersonalRoute` | the route's |

Addresses members add (none, key, person) never leave public https, and a credential goes only
to the address it was stored for. A person's token is looked up by workspace, person,
connection and address together, and nothing falls back to another holder's.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import assert_never

import httpx
from cryptography.fernet import MultiFernet
from daimon.core.config import McpIdentitySettings, SignedIdentityServer
from daimon.core.connections.model import Person
from daimon.core.connections.personal_route import NotSetUp, PersonalRoute
from daimon.core.connections.signing import NO_DIRECT_CALLS, DirectCallRefused, signed_session
from daimon.core.errors import DaimonError
from daimon.core.github_credentials import decrypt_token
from daimon.core.mcp_oauth.connector_tokens import (
    REFRESH_EARLY,
    ConnectorReconnectRequiredError,
    refresh_connector_token,
)
from daimon.core.mcp_tool_call import (
    INTERACTIVE_LIMITS,
    McpCallError,
    McpToolSession,
    Resolver,
    mcp_tool_session,
    resolve_public_address,
)
from daimon.core.stores import connector_tokens as token_store
from daimon.core.stores.connections import ConnectionRow
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@dataclass(frozen=True, slots=True)
class UpstreamDeps:
    """What dialling needs. `resolve` and `wire` are the network seams, for tests."""

    sessions: async_sessionmaker[AsyncSession]
    fernet: MultiFernet
    identity: McpIdentitySettings
    route: PersonalRoute
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    resolve: Resolver = resolve_public_address
    wire: httpx.AsyncBaseTransport | None = None


@dataclass(frozen=True, slots=True)
class NeedsSignIn:
    """The person has no working sign-in to this connection yet."""

    connection: ConnectionRow


@dataclass(frozen=True, slots=True)
class Refused:
    """`text` is the plain reason, for the person."""

    text: str


async def open_upstream(
    deps: UpstreamDeps, person: Person, conn: ConnectionRow, *, stack: AsyncExitStack
) -> McpToolSession | NeedsSignIn | Refused:
    """An initialised session, closed when `stack` closes; or why there is none.

    A network failure raises `McpCallError`, as a call on the session would.
    """
    if conn.tenant_id != person.tenant_id:
        return Refused(f"{conn.name} is not available here.")
    now = deps.clock()
    try:
        match conn.sign_in:
            case "none":
                opened = _public(deps, conn, None)
            case "key":
                if conn.key_ciphertext is None:
                    return Refused(f"{conn.name} has no key yet. Ask its owner.")
                opened = _public(deps, conn, decrypt_token(deps.fernet, conn.key_ciphertext))
            case "person":
                token = await _person_token(deps, person, conn)
                if not isinstance(token, str):
                    return token
                opened = _public(deps, conn, token)
            case "signed":
                server = _operator_server(deps.identity, conn)
                allowed = await deps.route.spaces_servers(deps.sessions, person, now=now)
                if allowed is not None and server.name not in allowed:
                    raise DirectCallRefused(NO_DIRECT_CALLS)
                opened = signed_session(
                    deps.identity,
                    server,
                    person,
                    limits=INTERACTIVE_LIMITS,
                    clock=deps.clock,
                    wire=deps.wire,
                )
            case "door":
                opened = deps.route.door_session(
                    _operator_server(deps.identity, conn), person, now=now
                )
            case _ as unreachable:
                assert_never(unreachable)
        try:
            return await stack.enter_async_context(opened)
        except McpCallError as err:
            if err.kind == "refused" and err.status == 401:
                if conn.sign_in == "person":
                    return NeedsSignIn(conn)
                if conn.sign_in == "key":
                    return Refused(f"{conn.name} did not accept its key. Ask its owner.")
            raise
    except (DirectCallRefused, NotSetUp) as refusal:
        return Refused(str(refusal))


def _public(
    deps: UpstreamDeps, conn: ConnectionRow, token: str | None
) -> AbstractAsyncContextManager[McpToolSession]:
    return mcp_tool_session(
        conn.url, token, resolve=deps.resolve, transport=deps.wire, limits=INTERACTIVE_LIMITS
    )


def _operator_server(identity: McpIdentitySettings, conn: ConnectionRow) -> SignedIdentityServer:
    server = next((s for s in identity.servers if s.name == conn.signed_server), None)
    if server is None:
        raise DirectCallRefused(NO_DIRECT_CALLS)
    return server


async def _person_token(
    deps: UpstreamDeps, person: Person, conn: ConnectionRow
) -> str | NeedsSignIn | Refused:
    """This person's own access token for this connection, renewed when near its end."""
    async with deps.sessions() as session:
        row = await token_store.get_connector_token(
            session,
            tenant_id=person.tenant_id,
            account_id=person.account_id,
            agent_id=conn.id,
            server_url=conn.url,
        )
    if row is None or row.refresh_owner != "daimon":
        return NeedsSignIn(conn)
    now = deps.clock()
    if row.expires_at is not None and row.expires_at - now <= REFRESH_EARLY:
        try:
            row = await refresh_connector_token(
                deps.sessions,
                tenant_id=person.tenant_id,
                token_id=row.id,
                fernet=deps.fernet,
                clock=deps.clock,
            )
        except ConnectorReconnectRequiredError:
            return NeedsSignIn(conn)
        except (DaimonError, httpx.HTTPError):
            if row.expires_at <= now:
                return Refused(
                    f"Your sign-in to {conn.name} ended and could not be renewed. "
                    "Try again in a moment."
                )
    return decrypt_token(deps.fernet, row.access_token_encrypted)
