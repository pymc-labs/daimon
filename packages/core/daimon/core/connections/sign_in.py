"""A person signs in to a connection with their own account.

The handshake is `daimon.core.mcp_oauth`'s. The connection's id is the flow's holder, so the
grant lands in `connector_tokens` under this person, this connection and its address, and
under nobody else.

Nothing is put on an agent: the grant is only stored. A flow is finished only while the
connection still exists at the address it began with.
"""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import httpx
from cryptography.fernet import MultiFernet
from daimon.core.connections.access import reachable
from daimon.core.connections.model import GONE, Actor, Person, Reach, Refused, keys_missing, manages
from daimon.core.credential_requests import mint_request_token
from daimon.core.errors import DaimonError
from daimon.core.mcp_oauth import begin_mcp_oauth_flow, exchange_authorization_code, start_url
from daimon.core.mcp_oauth.connector_tokens import store_connector_grant
from daimon.core.mcp_oauth.flow import refresh_scope, registered_client
from daimon.core.mcp_oauth.handshake import FLOW_TTL
from daimon.core.platform_words import space_for, words_for
from daimon.core.stores import connection_consents
from daimon.core.stores import connections as connections_store
from daimon.core.stores import connector_tokens as token_store
from daimon.core.stores import credential_requests as requests_store
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.domain import CHAT_PLATFORMS, CredentialRequestRow, McpOAuthFlowRow
from daimon.core.stores.platform_names import account_names
from daimon.core.stores.workspace_members import list_synced
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.connections.calls import CallDeps, Caller


class ConnectionSignInRefusedError(DaimonError):
    """The connection is gone or its address changed since the sign-in began; nothing is stored."""


async def begin(
    session: AsyncSession,
    person: Person,
    conn: ConnectionRow,
    app_root_url: str,
    now: dt.datetime,
) -> str:
    """The sign-in link for this person, valid ten minutes. Show it to them alone.

    The caller has already decided that the person reaches `conn`.
    """
    if conn.tenant_id != person.tenant_id or conn.sign_in != "person":
        raise ValueError("only a person's own sign-in to a connection of their workspace begins")
    request = await requests_store.create_credential_request(
        session,
        token=mint_request_token(),
        kind="mcp_oauth",
        tenant_id=conn.tenant_id,
        agent_id=conn.id,
        account_id=person.account_id,
        target=conn.name,
        mcp_server_url=conn.url,
        requester_platform_user_id=person.platform_user_id,
        channel_id="",
        expires_at=now + FLOW_TTL,
        idempotency_key=uuid.uuid4(),
        connection_id=conn.id,
        target_ma_agent_id=str(conn.id),
        target_name=conn.name,
        requested_work=None,
        platform=person.platform,
    )
    spent = await requests_store.consume_credential_request(session, token=request.token, now=now)
    assert spent is not None  # minted a line above, in this transaction
    flow = await begin_mcp_oauth_flow(session, request=spent, app_root_url=app_root_url, now=now)
    return start_url(app_root_url, state=flow.state)


@dataclass(frozen=True, slots=True)
class SignInFor:
    """Whose Daimon a sign-in link connects to, as the chat names them."""

    person: str
    workspace: str


async def whose(
    session: AsyncSession, flow: McpOAuthFlowRow, request: CredentialRequestRow
) -> SignInFor:
    """The person and workspace a sign-in link belongs to, for the page its holder first sees.

    Whoever opens the link gets the account they sign in with stored as this person's, so the
    page says whose it is. A person with no stored name is "this account"; a workspace with no
    stored name is the platform's word for it.
    """
    names = await account_names(session, tenant_id=flow.tenant_id, account_ids=[flow.account_id])
    synced = await list_synced(session, tenant_ids=[flow.tenant_id])
    platform = request.platform
    place = (
        f"{words_for(platform).label} {space_for(platform)}"
        if platform in CHAT_PLATFORMS
        else space_for(None)
    )
    return SignInFor(
        person=names.get(flow.account_id, "this account"),
        workspace=synced.get(flow.tenant_id, place),
    )


def is_connection_flow(request: CredentialRequestRow | None, flow: McpOAuthFlowRow) -> bool:
    """Whether the flow is a connection's: the request that began it names the connection."""
    return request is not None and request.connection_id == flow.agent_id


async def _connection_of(session: AsyncSession, flow: McpOAuthFlowRow) -> ConnectionRow | None:
    """The connection the flow signs in to, if it still exists at the flow's address."""
    conn = await connections_store.get_connection(
        session, tenant_id=flow.tenant_id, connection_id=flow.agent_id
    )
    return (
        conn
        if conn is not None and conn.sign_in == "person" and conn.url == flow.mcp_server_url
        else None
    )


Work = Callable[[AsyncSession, ConnectionRow], Awaitable[None]]


async def complete(
    http: httpx.AsyncClient,
    *,
    flow: McpOAuthFlowRow,
    code: str,
    fernet: MultiFernet,
    now: dt.datetime,
    session_factory: async_sessionmaker[AsyncSession],
    configured_client: bool = False,
    prepare: Callable[[str], Awaitable[Work]] | None = None,
) -> ConnectionRow:
    """Exchange the code and store the person's grant; the flow row is already spent. `prepare`
    gets the new access token and answers with what is done in the grant's own transaction.

    Raises `ConnectionSignInRefusedError`, storing nothing, if the connection changed or went
    while the person was signing in.
    """
    client = registered_client(flow, fernet=fernet)
    assert flow.token_endpoint is not None  # narrowed by registered_client
    tokens = await exchange_authorization_code(
        http,
        token_endpoint=flow.token_endpoint,
        code=code,
        code_verifier=flow.code_verifier,
        client=client,
        redirect_uri=flow.redirect_uri,
        resource=flow.resource,
    )
    if configured_client:
        tokens = tokens.model_copy(update={"scope": refresh_scope(tokens.scope, flow.scope)})
    work = None if prepare is None else await prepare(tokens.access_token)
    async with session_factory() as session, session.begin():
        conn = await _connection_of(session, flow)
        if conn is None:
            raise ConnectionSignInRefusedError("the connection changed during sign-in")
        await store_connector_grant(
            session, flow=flow, tokens=tokens, client=client, fernet=fernet, now=now
        )
        if work is not None:
            await work(session, conn)
    return conn


async def end(session: AsyncSession, person: Person, conn: ConnectionRow) -> bool:
    """Sign this person out of the connection: their grant is deleted with their yeses
    for it, nobody else's is touched. False when they were not signed in."""
    await connection_consents.end_for_person(
        session,
        tenant_id=person.tenant_id,
        account_id=person.account_id,
        connection_id=conn.id,
    )
    row = await token_store.get_connector_token(
        session,
        tenant_id=person.tenant_id,
        account_id=person.account_id,
        agent_id=conn.id,
        server_url=conn.url,
    )
    if row is None:
        return False
    await token_store.delete_connector_token(session, tenant_id=person.tenant_id, token_id=row.id)
    return True


async def held(session: AsyncSession, person: Person) -> list[ConnectionRow]:
    """The connections this person is signed in to with their own account, in the workspace's
    order, also those they no longer reach."""
    return [
        conn
        for conn in await connections_store.list_connections(session, tenant_id=person.tenant_id)
        if conn.sign_in == "person"
        and await token_store.has_token(session, agent_id=conn.id, account_id=person.account_id)
    ]


# --- the link, and what to say where it is missing ---------------------------------

#: Why a sign-in was not started.
NO_OWN_SIGN_IN: Final = "People do not sign in to this connection themselves. Use it as it is."
ASK_ME: Final = (
    "{name} needs your own sign-in, which I can't get here. Ask me directly in a private chat."
)
SIGN_IN_NOT_SET_UP: Final = "Sign-in is not set up on this Daimon yet. Ask whoever runs Daimon."


async def sign_in_link(deps: CallDeps, person: Person, conn: ConnectionRow) -> str | None:
    """A sign-in link for this person, good for ten minutes, to show only to them; None where
    no sign-in address is set up."""
    if deps.app_root_url is None:
        return None
    async with deps.upstream.sessions.begin() as session:
        return await begin(session, person, conn, deps.app_root_url, deps.upstream.clock())


async def signs_in_to(
    deps: CallDeps, actor: Actor, connection_id: uuid.UUID
) -> ConnectionRow | Refused:
    """The connection, where the asker may sign in to it, by the one rule every place that
    offers a sign-in follows: they reach or manage it, each person signs in to it, and this
    Daimon has keys and an address for it."""
    person = actor.person
    async with deps.upstream.sessions() as session:
        conn = await connections_store.get_connection(
            session, tenant_id=person.tenant_id, connection_id=connection_id
        )
    if conn is None or not (
        manages(actor, conn)
        or any(
            reach.connection.id == conn.id
            for reach in await reachable(deps.upstream.sessions, person, now=deps.upstream.clock())
        )
    ):
        return Refused(GONE)
    if conn.sign_in != "person":
        return Refused(NO_OWN_SIGN_IN)
    if (missing := keys_missing(deps.upstream.fernet, conn.sign_in)) is not None:
        return Refused(missing)
    return Refused(SIGN_IN_NOT_SET_UP) if deps.app_root_url is None else conn


async def sign_in_refusal(deps: CallDeps, actor: Actor, connection_id: uuid.UUID) -> Refused | None:
    """Why the asker cannot sign in to this connection, asked before a link is made; None
    where they can."""
    found = await signs_in_to(deps, actor, connection_id)
    return found if isinstance(found, Refused) else None


async def start_sign_in(deps: CallDeps, actor: Actor, connection_id: uuid.UUID) -> str | Refused:
    """A sign-in link for the asker alone, good for ten minutes."""
    found = await signs_in_to(deps, actor, connection_id)
    if isinstance(found, Refused):
        return found
    link = await sign_in_link(deps, actor.person, found)
    return Refused(SIGN_IN_NOT_SET_UP) if link is None else link


async def end_sign_in(
    sessions: async_sessionmaker[AsyncSession], person: Person, connection_id: uuid.UUID
) -> bool:
    """Sign this person out of a connection of their workspace, whether or not they still
    reach it: only their own sign-in is deleted. False when they were not signed in."""
    async with sessions.begin() as session:
        conn = await connections_store.get_connection(
            session, tenant_id=person.tenant_id, connection_id=connection_id
        )
        return conn is not None and await end(session, person, conn)


async def how_to_sign_in(deps: CallDeps, caller: Caller, reach: Reach) -> str:
    """What the caller reads where the sign-in is missing. A link signs in whoever opens it as
    the person it was made for, so an agent never gets one: it asks for the button instead, or,
    where nobody is there to press, for a chat with itself."""
    conn = reach.connection
    if not isinstance(caller, Person):
        if not caller.turn.asks:
            return ASK_ME.format(name=conn.name)
        return f"Sign in to {conn.name} first: call sign_in_to_connection. Then call again."
    link = await sign_in_link(deps, caller, conn)
    if link is None:
        return f"{conn.name} needs your sign-in. {SIGN_IN_NOT_SET_UP}"
    return f"Sign in to {conn.name} first: {link}. Then call again."
