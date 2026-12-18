"""Open a session to a connection's server for one person, by the connection's sign-in kind.

This only dials, as a tool session (`open_upstream`) or as a plain http client for skills and
knowledge (`open_channel`); both apply the same rules (`plan_upstream`). Whether the person
may reach the connection or call a tool is decided before (`decide`), and this never decides
it again, except that a connection of another workspace is never dialled.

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
from contextlib import AsyncExitStack
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import assert_never

import httpx
from cryptography.fernet import MultiFernet
from daimon.core.config import McpIdentitySettings, SignedIdentityServer
from daimon.core.connections.model import Person
from daimon.core.connections.personal_route import NotSetUp, PersonalRoute
from daimon.core.connections.signing import (
    NO_DIRECT_CALLS,
    DirectCallRefused,
    signed_client,
    signed_session,
)
from daimon.core.errors import DaimonError
from daimon.core.github_credentials import decrypt_token
from daimon.core.mcp_oauth.connector_tokens import (
    REFRESH_EARLY,
    ConnectorReconnectRequiredError,
    refresh_connector_token,
)
from daimon.core.mcp_skills.protocol import Endpoint
from daimon.core.mcp_tool_call import (
    INTERACTIVE_LIMITS,
    Limits,
    McpCallError,
    McpToolSession,
    Resolver,
    check_public_target,
    mcp_tool_session,
    pinned_http_client,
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


@dataclass(frozen=True, slots=True)
class _Public:
    """An address a member may add: public https, pinned, with this credential if any."""

    token: str | None


@dataclass(frozen=True, slots=True)
class _Signed:
    server: SignedIdentityServer


@dataclass(frozen=True, slots=True)
class _Door:
    server: SignedIdentityServer


Plan = _Public | _Signed | _Door
"""How one person reaches one connection, once the sign-in rules have been applied."""


@dataclass(frozen=True, slots=True)
class Channel:
    """An open http client for a connection and the endpoint to use it with, for the calls
    that are not a tool session (skills and knowledge)."""

    http: httpx.AsyncClient
    endpoint: Endpoint


async def plan_upstream(
    deps: UpstreamDeps, person: Person, conn: ConnectionRow
) -> Plan | NeedsSignIn | Refused:
    """Apply the sign-in rules of `conn` for `person`; nothing is dialled yet. The one place
    that decides which address and which credential a person's call uses."""
    if conn.tenant_id != person.tenant_id:
        return Refused(f"{conn.name} is not available here.")
    try:
        match conn.sign_in:
            case "none":
                return _Public(None)
            case "key":
                if conn.key_ciphertext is None:
                    return Refused(
                        f"{conn.name} has no key yet. Save its key first."
                        if conn.added_by == person.account_id
                        else f"{conn.name} has no key yet. Ask whoever added it."
                    )
                return _Public(decrypt_token(deps.fernet, conn.key_ciphertext))
            case "person":
                token = await _person_token(deps, person, conn)
                return _Public(token) if isinstance(token, str) else token
            case "signed":
                server = _operator_server(deps.identity, conn)
                allowed = await deps.route.spaces_servers(deps.sessions, person, now=deps.clock())
                if allowed is not None and server.name not in allowed:
                    raise DirectCallRefused(NO_DIRECT_CALLS)
                return _Signed(server)
            case "door":
                return _Door(_operator_server(deps.identity, conn))
            case _ as unreachable:
                assert_never(unreachable)
    except DirectCallRefused as refusal:
        return Refused(str(refusal))


def fingerprint(plan: Plan, person: Person) -> str:
    """What stands for the credential of `plan`, to key what is cached for it: the token, or
    for a signed or door server, the server and person its tokens are made for."""
    match plan:
        case _Public(token):
            return token or ""
        case _Signed(server) | _Door(server):
            return f"{server.name}:{person.account_id}"
        case _ as unreachable:
            assert_never(unreachable)


def signed_out(conn: ConnectionRow, status: int | None) -> NeedsSignIn | Refused | None:
    """What an HTTP `status` from `conn`'s server means for the person's sign-in, or None
    when it is not a refusal of the person (a server that is down or slow is not one). Only a
    401 on a person's own sign-in or on a key has a fix the person holds."""
    if status not in (401, 403):
        return None
    if status == 401 and conn.sign_in == "person":
        return NeedsSignIn(conn)
    if status == 401 and conn.sign_in == "key":
        return Refused(f"{conn.name} did not accept its key. Ask its owner.")
    return Refused(f"{conn.name} did not let you in. Ask whoever added it.")


async def open_upstream(
    deps: UpstreamDeps,
    person: Person,
    conn: ConnectionRow,
    *,
    stack: AsyncExitStack,
    plan: Plan | None = None,
    limits: Limits = INTERACTIVE_LIMITS,
) -> McpToolSession | NeedsSignIn | Refused:
    """An initialised session, closed when `stack` closes; or why there is none. `plan` is
    what `plan_upstream` gave, when the caller already has it; `limits` bound each request
    (a door's route sets its own).

    A network failure raises `McpCallError`, as a call on the session would.
    """
    if plan is None:
        planned = await plan_upstream(deps, person, conn)
        if isinstance(planned, NeedsSignIn | Refused):
            return planned
        plan = planned
    try:
        match plan:
            case _Public(token):
                opened = mcp_tool_session(
                    conn.url,
                    token,
                    resolve=deps.resolve,
                    transport=deps.wire,
                    limits=limits,
                )
            case _Signed(server):
                opened = signed_session(
                    deps.identity,
                    server,
                    person,
                    limits=limits,
                    clock=deps.clock,
                    wire=deps.wire,
                )
            case _Door(server):
                opened = deps.route.door_session(server, person, now=deps.clock())
        try:
            return await stack.enter_async_context(opened)
        except McpCallError as err:
            if err.kind == "refused" and (refusal := signed_out(conn, err.status)) is not None:
                return refusal
            raise
    except (DirectCallRefused, NotSetUp) as refusal:
        return Refused(str(refusal))


async def open_channel(
    deps: UpstreamDeps,
    person: Person,
    conn: ConnectionRow,
    *,
    stack: AsyncExitStack,
    plan: Plan | None = None,
) -> Channel | NeedsSignIn | Refused:
    """`open_upstream` for what is read over plain http (skills and knowledge): the same
    address, pinning, credential and signing, but no tool session is opened. A door
    connection is refused: its route hands out sessions only."""
    if plan is None:
        planned = await plan_upstream(deps, person, conn)
        if isinstance(planned, NeedsSignIn | Refused):
            return planned
        plan = planned
    try:
        match plan:
            case _Public(token):
                check_public_target(conn.url)
                http = await stack.enter_async_context(
                    pinned_http_client(
                        resolve=deps.resolve,
                        transport=deps.wire,
                        timeout=INTERACTIVE_LIMITS.timeout_s,
                    )
                )
                return Channel(http, Endpoint(conn.url, token))
            case _Signed(server):
                http = await stack.enter_async_context(
                    signed_client(
                        deps.identity,
                        server,
                        person,
                        limits=INTERACTIVE_LIMITS,
                        clock=deps.clock,
                        wire=deps.wire,
                    )
                )
                return Channel(http, Endpoint(server.url))
            case _Door(server):
                deps.route.door_session(server, person, now=deps.clock())  # raises if not set up
                return Refused(f"{conn.name} serves no skills or knowledge through this sign-in.")
    except McpCallError:  # the address is not one a member may add
        return Refused(f"{conn.name} is not at an address Daimon may reach.")
    except (DirectCallRefused, NotSetUp) as refusal:
        return Refused(str(refusal))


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
