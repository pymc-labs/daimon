"""Chat tools for what a person must do on a card of their own: connect a server, enter a
connection's shared key, or sign in to one.

Each posts one card only the asker can press (`connections.connect` holds every rule of it). A
key is typed into a private form and a sign-in link is shown to the asker alone, so neither
passes through a conversation. Where a chat shows no card, the person opens the same request in
the web app.
"""

from __future__ import annotations

from typing import Annotated, Final

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._live_asker import Asking
from daimon.adapters.mcp.tools._web_url import tenant_links
from daimon.adapters.mcp.tools.connections import (
    Handle,
    _asker,  # pyright: ignore[reportPrivateUsage]
    _entry,  # pyright: ignore[reportPrivateUsage]
    _say,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.credential_requests import (
    PRIVATE_CHAT_CARDS,
    _mint_and_post,  # pyright: ignore[reportPrivateUsage]
    _require_origin,  # pyright: ignore[reportPrivateUsage]
    _require_requestable_platform,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.connections import connect, keys, sign_in
from daimon.core.connections.agent_use import PRIVATE_ONLY, YOUR_OWN, agent_use, named_for_yes
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect import Proposed
from daimon.core.connections.here import Here, here
from daimon.core.connections.model import Actor, Done, Refused, manages
from daimon.core.continuity.continuation import MAX_REQUESTED_WORK, sanitize_requested_work
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.turn_origin import origin_place
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import Field

_KEY_NEXT: Final = "It works once the person has entered its shared key, never here:"
_TOOLS_NEXT: Final = "what_can_i_use lists its tools."
_SIGN_IN_NEXT: Final = "It works once the person has signed in: what_can_i_use has their link."
_YOU_GO_ON: Final = "You go on with their work by yourself after that, so end your reply now."
_ASK_AGAIN: Final = "Ask them to write to you here again after that."

RequestedWork = Annotated[
    str | None,
    Field(
        description="The work that waits for this, in the person's own words. It runs by itself "
        "once they are done. Omit it when they asked for nothing else; the request itself is "
        "never a task."
    ),
]


async def _own_turn(
    runtime: McpRuntime, auth: AuthIdentity, origin_context_id: str | None
) -> TurnOriginRow:
    """The asker's own turn, in chat or in the web app: only they can answer the card."""
    origin = await _require_origin(runtime, auth, origin_context_id)
    if not origin.attended:
        raise ToolError(YOUR_OWN)
    return origin


async def _here(deps: CallDeps, asking: Asking) -> Here:
    """Where the card goes, before any server is asked."""
    found = await here(deps.upstream.sessions, asking.turn, now=deps.upstream.clock())
    if isinstance(found, Refused):
        raise ToolError(found.text)
    return found


async def _responder(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow
) -> BetaManagedAgentsAgent:
    return await retrieve_agent(
        runtime.client,
        origin.responder_ma_agent_id,
        scope=resource_scope(tenant_id=str(auth.tenant_id)),
        records=runtime.session_factory,
    )


async def _post(
    runtime: McpRuntime,
    auth: AuthIdentity,
    asking: Asking | None,
    origin: TurnOriginRow,
    agent: BetaManagedAgentsAgent,
    *,
    card: Proposed,
    requested_work: str | None,
) -> str:
    """Post the asker's card, or make the request the web app shows; what to tell them."""
    work = sanitize_requested_work(requested_work, echoes=(agent.name, card.name))
    posted = await _mint_and_post(
        runtime,
        auth,
        kind=card.kind,
        # The name is what people read; the id and the address find the server again when the
        # card is pressed.
        target=card.name,
        mcp_server_url=card.url,
        connection_id=card.connection_id,
        agent_id=derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=str(agent.id)),
        ma_agent=agent,
        requester_platform_user_id=_require_requestable_platform(auth),
        agent_name=agent.name,
        purpose=card.name,
        channel_id=origin.thread_id,
        origin=origin,
        requested_work=None if work is None else work[:MAX_REQUESTED_WORK],
        changes_agent=False,
        shown=card.shown,
        own_turn=asking is not None and asking.turn.own,
    )
    if posted.instruction:
        return posted.instruction
    links = await tenant_links(runtime, auth)
    url = None if links is None else links.connection_request(posted.message_id)
    where = "Connections in the web app" if url is None else f"this link: {url}"
    goes_on = origin_place(origin) != "dm" or origin.platform in PRIVATE_CHAT_CARDS
    after = _YOU_GO_ON if goes_on else _ASK_AGAIN
    return f"Tell the person to open {where} and finish connecting {card.name} there. {after}"


async def _next_step(
    runtime: McpRuntime, auth: AuthIdentity, deps: CallDeps, actor: Actor, conn: ConnectionRow
) -> str:
    """What stands between the person and this connection's tools, for their coding tool."""
    needs = await connect.still_needs(deps, actor.person, conn)
    if needs is None:
        return _TOOLS_NEXT
    if needs == "sign_in":
        return _SIGN_IN_NEXT
    if not manages(actor, conn):
        return connect.NO_KEY
    links = await tenant_links(runtime, auth)
    page = None if links is None else links.connections(str(conn.id))
    ask = f'they ask Daimon in a private chat to "set the key of {conn.name}".'
    return f"{_KEY_NEXT} {ask if page is None else f'they open {page}'}"


async def add_connection_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin_context_id: str | None,
    url: str,
    name: str | None,
    requested_work: str | None,
) -> str:
    deps, actor, asking = await _asker(runtime, auth)
    if asking is None:
        # A person's own coding tool: no agent asks, and it shows no card.
        have, _ = await connect.known(deps, actor, url)
        if have is not None:
            next_step = await _next_step(runtime, auth, deps, actor, have)
            raise ToolError(f"They have this server already: {have.name}. {next_step}")
        outcome = await connect.add_alone(deps, actor, url=url, name=name, once=True)
        text = _say(outcome)
        if not isinstance(outcome, Done) or outcome.connection is None:
            return text
        return f"{text} {await _next_step(runtime, auth, deps, actor, outcome.connection)}"
    origin = await _own_turn(runtime, auth, origin_context_id)
    card = await connect.propose(deps, actor, url=url, name=name, here=await _here(deps, asking))
    if isinstance(card, Refused):
        raise ToolError(card.text)
    return await _post(
        runtime,
        auth,
        asking,
        origin,
        await _responder(runtime, auth, origin),
        card=card,
        requested_work=requested_work,
    )


async def set_connection_key_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    connection: str,
    origin_context_id: str | None,
    requested_work: str | None = None,
) -> str:
    deps, actor, asking = await _asker(runtime, auth, posts_card=True)
    conn = (await _entry(deps, actor, connection)).connection
    if (refusal := keys.key_refusal(deps.changes, actor, conn)) is not None:
        raise ToolError(refusal.text)
    origin = await _own_turn(runtime, auth, origin_context_id)
    return await _post(
        runtime,
        auth,
        asking,
        origin,
        await _responder(runtime, auth, origin),
        card=connect.key_card(conn),
        requested_work=requested_work,
    )


async def _in_use(deps: CallDeps, asking: Asking, name: str) -> ConnectionRow | Refused:
    """The connection the person may sign in to where they ask: the card is also their yes, so
    it need not be one the agent may use yet."""
    use = await agent_use(
        deps.upstream.sessions, deps.settings, asking.turn, now=deps.upstream.clock()
    )
    if isinstance(use, Refused):
        return use
    reach = named_for_yes(use, name)
    if isinstance(reach, Refused):
        return reach
    hidden = use.room.kind != "private" and reach not in (*use.usable, *use.waiting)
    if hidden and reach.connection.sign_in != "person":
        # No card follows, so its answer must not tell the room that they have it.
        return Refused(PRIVATE_ONLY)
    return reach.connection


async def sign_in_to_connection_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    connection: str,
    sign_out: bool,
    origin_context_id: str | None,
    requested_work: str | None = None,
) -> str:
    deps, actor, asking = await _asker(runtime, auth)
    conn = None if asking is None else await _in_use(deps, asking, connection)
    if not isinstance(conn, ConnectionRow):
        # In a room an agent never names a connection it may not use there.
        if conn is not None and asking is not None and asking.turn.place.hide_personal:
            raise ToolError(conn.text)
        conn = (await _entry(deps, actor, connection)).connection
    if sign_out:
        gone = await sign_in.end_sign_in(deps.upstream.sessions, actor.person, conn.id)
        return (
            f"You are signed out of {conn.name}."
            if gone
            else f"You were not signed in to {conn.name}."
        )
    where = Here() if asking is None else await _here(deps, asking)
    card = await connect.sign_in_card(deps, actor, conn, here=where)
    if isinstance(card, Refused):
        raise ToolError(card.text)
    origin = await _own_turn(runtime, auth, origin_context_id)
    return await _post(
        runtime,
        auth,
        asking,
        origin,
        await _responder(runtime, auth, origin),
        card=card,
        requested_work=requested_work,
    )


def register_connection_form_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool()
    async def add_connection(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        url: Annotated[str, Field(description="The server's public https address.")],
        origin_context_id: str | None = None,
        name: Annotated[
            str | None, Field(description="Only a name the person chose. Omit it otherwise.")
        ] = None,
        requested_work: RequestedWork = None,
    ) -> str:
        """Connect or add an MCP server for the person who asks, such as "connect Linear and file
        this bug" or "add the Linear MCP server with a token". Daimon asks the MCP server which
        sign-in it wants, so never ask the person: call this at once with the address. In chat it
        posts one card that only the asker can press. There they choose who it is for, which also
        lets you use it here, and enter a key or sign in where the server wants it, never in chat.
        Pass what they want done as requested_work: you go on with it by yourself afterwards. Where
        a chat shows no card, you get a link for the person."""
        return await add_connection_impl(
            runtime,
            await _auth(ctx),
            origin_context_id=origin_context_id,
            url=url,
            name=name,
            requested_work=requested_work,
        )

    @mcp.tool()
    async def set_connection_key(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
        connection: Handle,
        requested_work: RequestedWork = None,
    ) -> str:
        """Ask the person for a new shared key of a connection that is there. Only the person
        who added the connection, or an admin, may; the connection must use a shared key. Posts
        a card in this conversation: only the asker can open its private form, and it expires in
        30 minutes. The key is typed into that form, never into chat or tool arguments, and
        everyone who uses the connection through Daimon then uses it. Where a chat shows no
        card, you get a link for the person. Needs an attended conversation."""
        return await set_connection_key_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            origin_context_id=origin_context_id,
            requested_work=requested_work,
        )

    @mcp.tool()
    async def sign_in_to_connection(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
        connection: Handle,
        sign_out: bool = False,
        requested_work: RequestedWork = None,
    ) -> str:
        """Let the person use their own account on a connection where each person has one, or
        sign them out with sign_out. Posts a card in this conversation for the asker alone:
        when they press it, their private sign-in link is shown only to them and works for ten
        minutes. The link never appears in chat. Signing out is done at once and posts nothing.
        Where a chat shows no card, you get a link for the person. Needs an attended
        conversation."""
        return await sign_in_to_connection_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            sign_out=sign_out,
            origin_context_id=origin_context_id,
            requested_work=requested_work,
        )
