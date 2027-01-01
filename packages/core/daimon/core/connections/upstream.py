"""Open a session to a connection's server for one person, by the connection's sign-in kind; or
for nobody, where an agent answers a person from outside (`agent_use`).

This only dials, as a session for tools (`open_upstream`) or as a plain http client for skills and
knowledge (`open_channel`); both apply the same rules (`plan_upstream`). Whether the person
may reach the connection or call a tool is decided before (`decide`), and this never decides
it again, except that a connection of another workspace is never dialled.

| Sign-in | Address | Credential |
| --- | --- | --- |
| none | the connection's, public https, pinned | none |
| key | the connection's, public https, pinned | the connection's key |
| person | the connection's, public https, pinned | this person's own token for this connection |
| signed | the declaration's | signed for this person or an agent's turn, fresh per request |
| signed, kept to its Spaces | the declaration's | the `Sender`'s: signed for each call's turn |

Addresses members add (none, key, person) never leave public https, and a credential goes only
to the address it was stored for. A person's token is looked up by workspace, person,
connection and address together, and nothing falls back to another holder's. An agent has no
sign-in of its own, and nobody's is never one.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from types import TracebackType
from typing import Final, Protocol, assert_never

import httpx
from cryptography.fernet import MultiFernet
from daimon.core.config import (
    DoorServer,
    McpIdentitySettings,
    McpOAuthClientSettings,
    SignedIdentityServer,
)
from daimon.core.connections.agent_use import AgentTurn
from daimon.core.connections.declared import agrees, server_of, serving
from daimon.core.connections.model import KEYS_OFF, Person, Refused
from daimon.core.connections.signing import (
    NO_DIRECT_CALLS,
    DirectCallRefused,
    agent_claims,
    direct_claims,
    signed_client,
    signed_session,
)
from daimon.core.errors import DaimonError
from daimon.core.github_credentials import decrypt_token
from daimon.core.mcp_identity import IdentityClaims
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
    Resolver,
    check_public_target,
    mcp_tool_session,
    pinned_http_client,
    resolve_public_address,
)
from daimon.core.place_decision import Operation
from daimon.core.signed_room import call_room
from daimon.core.stores import connector_tokens as token_store
from daimon.core.stores.connections import ConnectionRow
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOT_FROM_HERE: Final = (
    "{name} can only be used in a chat with Daimon or from a coding tool, not here. Ask an admin."
)


class Opened(Protocol):
    """An open session with a server: what it says about its tools, and calls of them."""

    @property
    def instructions(self) -> str | None: ...
    async def list_tools(self) -> Sequence[dict[str, JsonValue]]: ...
    async def call_tool_result(
        self, name: str, arguments: Mapping[str, JsonValue]
    ) -> dict[str, JsonValue]: ...


class Sender(Protocol):
    """Opens a session with a server that wants the whole turn signed with each call: who asks,
    where, and which Spaces read the answer. Only the MCP service has one, as only it holds the
    key. It decides no access."""

    def open(
        self,
        server: DoorServer,
        caller: Person | AgentTurn,
        limits: Limits,
        *,
        by_rule: bool,
        connection: ConnectionRow,
    ) -> Opened: ...


@dataclass(frozen=True, slots=True)
class UpstreamDeps:
    """What dialling needs. `resolve` and `wire` are the network seams, for tests; `sender` is
    None in every process but the MCP service."""

    sessions: async_sessionmaker[AsyncSession]
    fernet: MultiFernet | None
    identity: McpIdentitySettings
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    resolve: Resolver = resolve_public_address
    wire: httpx.AsyncBaseTransport | None = None
    sender: Sender | None = None
    oauth_clients: Sequence[McpOAuthClientSettings] | None = None
    """The operator's own OAuth clients: a person's sign-in made with one is not replaced."""


@dataclass(frozen=True, slots=True)
class NeedsSignIn:
    """The person has no working sign-in to this connection yet."""

    connection: ConnectionRow


@dataclass(frozen=True, slots=True)
class _Public:
    """An address a member may add: public https, pinned, with this credential if any."""

    token: str | None


@dataclass(frozen=True, slots=True)
class _Signed:
    server: SignedIdentityServer
    claims: IdentityClaims


@dataclass(frozen=True, slots=True)
class _Sent:
    server: DoorServer
    sender: Sender
    caller: Person | AgentTurn


Plan = _Public | _Signed | _Sent
"""How one person reaches one connection, once the sign-in rules have been applied."""


@dataclass(frozen=True, slots=True)
class Channel:
    """An open http client for a connection and the endpoint to use it with, for the calls
    that are not a tool session (skills and knowledge)."""

    http: httpx.AsyncClient
    endpoint: Endpoint


async def plan_upstream(
    deps: UpstreamDeps, user: Person | None, conn: ConnectionRow, *, turn: AgentTurn | None = None
) -> Plan | NeedsSignIn | Refused:
    """Apply the sign-in rules of `conn` for `user`; nothing is dialled yet. The one place
    that decides which address and which credential a call uses. `turn` is an agent's, whose
    call is signed for its place too; without one the person uses their own app."""
    if user is not None and conn.tenant_id != user.tenant_id:
        return Refused(f"{conn.name} is not available here.")
    fernet = deps.fernet
    try:
        match conn.sign_in:
            case "none":
                return _Public(None)
            case "signed":
                if user is None:
                    return NeedsSignIn(conn)
                server = _operator_server(deps.identity, conn, user)
                if isinstance(server, Refused):
                    return server
                if not isinstance(server, DoorServer):
                    return _Signed(server, await _claims(deps, server, user, turn))
                if deps.sender is None:
                    return Refused(NOT_FROM_HERE.format(name=conn.name))
                return _Sent(server, deps.sender, turn or user)
            case "key":
                if fernet is None:
                    return Refused(KEYS_OFF)
                if conn.key_ciphertext is None:
                    return Refused(
                        f"{conn.name} has no key yet. Save its key first."
                        if user is not None and conn.added_by == user.account_id
                        else f"{conn.name} has no key yet. Ask whoever added it."
                    )
                return _Public(decrypt_token(fernet, conn.key_ciphertext))
            case "person":
                if user is None:
                    return NeedsSignIn(conn)
                if fernet is None:
                    return Refused(KEYS_OFF)
                token = await _person_token(deps, fernet, user, conn)
                return _Public(token) if isinstance(token, str) else token
            case _ as unreachable:
                assert_never(unreachable)
    except DirectCallRefused as refusal:
        return Refused(str(refusal))


def asked_here(deps: UpstreamDeps, conn: ConnectionRow) -> bool:
    """Whether this process can ask `conn`'s server at all: one that wants a `Sender` is asked by
    the MCP service alone."""
    return deps.sender is not None or not isinstance(server_of(deps.identity, conn), DoorServer)


def fingerprint(plan: Plan) -> str:
    """What stands for the credential of `plan`, to key what is cached for it: the token, or
    for a signed server, the server and whom and where its tokens name."""
    match plan:
        case _Public(token):
            return token or ""
        case _Signed(server, claims):
            return f"{server.name}:{claims}"
        case _Sent(server):
            return server.name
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


async def _forget_refused_token(
    deps: UpstreamDeps,
    person: Person | None,
    conn: ConnectionRow,
    plan: Plan,
    err: BaseException | None,
) -> None:
    """Where `err` says the server refused the person's own sign-in, one that has not expired,
    keep it no longer, or they are sent to sign in and told they have the server already, for
    ever. Only the token that was sent goes; one made since is another sign-in."""
    if not isinstance(err, McpCallError) or person is None or deps.fernet is None:
        return
    if not isinstance(plan, _Public) or not isinstance(signed_out(conn, err.status), NeedsSignIn):
        return
    async with deps.sessions.begin() as session:
        row = await token_store.get_connector_token(
            session,
            tenant_id=person.tenant_id,
            account_id=person.account_id,
            agent_id=conn.id,
            server_url=conn.url,
        )
        if row is not None and decrypt_token(deps.fernet, row.access_token_encrypted) == plan.token:
            await token_store.delete_connector_token(
                session, tenant_id=person.tenant_id, token_id=row.id, read_at=row.updated_at
            )


async def open_upstream(
    deps: UpstreamDeps,
    user: Person | None,
    conn: ConnectionRow,
    *,
    stack: AsyncExitStack,
    plan: Plan | None = None,
    turn: AgentTurn | None = None,
    limits: Limits = INTERACTIVE_LIMITS,
    by_rule: bool = False,
) -> Opened | NeedsSignIn | Refused:
    """An initialised session, closed when `stack` closes; or why there is none. `plan` is
    what `plan_upstream` gave, when the caller already has it; `limits` bound each request,
    except a call through a `Sender`, which has its own. `by_rule` says an agent makes a change
    without asking first, as an admin gave the tool full access: a `Sender` signs that.

    A network failure raises `McpCallError`, as a call on the session would.
    """
    if plan is None:
        planned = await plan_upstream(deps, user, conn, turn=turn)
        if isinstance(planned, NeedsSignIn | Refused):
            return planned
        plan = planned
    try:
        match plan:
            case _Sent(server, sender, caller):
                return sender.open(server, caller, limits, by_rule=by_rule, connection=conn)
            case _Public(token):
                opened = mcp_tool_session(
                    conn.url,
                    token,
                    resolve=deps.resolve,
                    transport=deps.wire,
                    limits=limits,
                )
            case _Signed(server, claims):
                opened = signed_session(
                    deps.identity,
                    server,
                    claims,
                    limits=limits,
                    clock=deps.clock,
                    wire=deps.wire,
                )

        async def refused_later(
            _kind: type[BaseException] | None, err: BaseException | None, _tb: TracebackType | None
        ) -> None:
            await _forget_refused_token(deps, user, conn, plan, err)

        # Some servers open a session for anybody and ask who it is at the first call.
        stack.push_async_exit(refused_later)
        try:
            return await stack.enter_async_context(opened)
        except McpCallError as err:
            if err.kind == "refused" and (refusal := signed_out(conn, err.status)) is not None:
                await _forget_refused_token(deps, user, conn, plan, err)
                return refusal
            raise
    except DirectCallRefused as refusal:
        return Refused(str(refusal))


async def open_channel(
    deps: UpstreamDeps,
    user: Person | None,
    conn: ConnectionRow,
    *,
    stack: AsyncExitStack,
    plan: Plan | None = None,
    turn: AgentTurn | None = None,
    limits: Limits = INTERACTIVE_LIMITS,
) -> Channel | NeedsSignIn | Refused | None:
    """`open_upstream` for what is read over plain http (skills and knowledge): the same
    address, pinning, credential and signing, but no tool session is opened. None for a
    server reached through a `Sender`, which has only tools."""
    if plan is None:
        planned = await plan_upstream(deps, user, conn, turn=turn)
        if isinstance(planned, NeedsSignIn | Refused):
            return planned
        plan = planned
    try:
        match plan:
            case _Sent():
                return None
            case _Public(token):
                check_public_target(conn.url)
                http = await stack.enter_async_context(
                    pinned_http_client(
                        resolve=deps.resolve,
                        transport=deps.wire,
                        timeout=limits.timeout_s,
                    )
                )
                return Channel(http, Endpoint(conn.url, token))
            case _Signed(server, claims):
                http = await stack.enter_async_context(
                    signed_client(
                        deps.identity,
                        server,
                        claims,
                        limits=limits,
                        clock=deps.clock,
                        wire=deps.wire,
                    )
                )
                return Channel(http, Endpoint(server.url))
    except McpCallError:  # the address is not one a member may add
        return Refused(f"{conn.name} is not at an address Daimon may reach.")
    except DirectCallRefused as refusal:
        return Refused(str(refusal))


async def _claims(
    deps: UpstreamDeps, server: SignedIdentityServer, person: Person, turn: AgentTurn | None
) -> IdentityClaims:
    """Whom and where a signed call names: the person alone from their own app, else the turn."""
    if turn is None:
        return direct_claims(server, person)
    asked = Operation(turn.agent_id, server.name, server.url)
    room = await call_room(
        deps.sessions, turn.place, asked, person=person.platform_user_id, now=deps.clock()
    )
    return agent_claims(server, turn, room)


def _operator_server(
    identity: McpIdentitySettings, conn: ConnectionRow, person: Person
) -> SignedIdentityServer | Refused:
    """The declaration a signed connection is dialled by, where it names the person's workspace
    now, whether or not the row was withdrawn yet. Where this process's settings and the
    row differ (a deploy is on), nothing is sent: the row says the rules others apply."""
    server = serving(identity, conn, f"{person.platform}:{person.workspace_id}")
    if server is None:
        return Refused(NO_DIRECT_CALLS)
    if not agrees(server, conn):
        return Refused(f"{conn.name} is being set up. Try again in a moment.", again=True)
    return server


def unsettled(deps: UpstreamDeps, person: Person | None, conn: ConnectionRow) -> Refused | None:
    """Why a call of a signed connection would not be sent while a deploy is on, for a process that
    sends none itself. A row this process's settings do not name is withdrawn once all agree, so
    until then it may still be served."""
    if person is None or conn.signed_server is None:
        return None
    server = _operator_server(deps.identity, conn, person)
    return replace(server, again=True) if isinstance(server, Refused) else None


async def _person_token(
    deps: UpstreamDeps, fernet: MultiFernet, person: Person, conn: ConnectionRow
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
                fernet=fernet,
                clock=deps.clock,
                clients=deps.oauth_clients,
            )
        except ConnectorReconnectRequiredError:
            return NeedsSignIn(conn)
        except (DaimonError, httpx.HTTPError):
            if row.expires_at <= now:
                return Refused(
                    f"Your sign-in to {conn.name} ended and could not be renewed. "
                    "Try again in a moment."
                )
    return decrypt_token(fernet, row.access_token_encrypted)
