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
    ExpectedAgent,
    Handle,
    _agent,  # pyright: ignore[reportPrivateUsage]
    _asker,  # pyright: ignore[reportPrivateUsage]
    _entry,  # pyright: ignore[reportPrivateUsage]
    _say,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.credential_requests import (
    _mint_and_post,  # pyright: ignore[reportPrivateUsage]
    _require_origin,  # pyright: ignore[reportPrivateUsage]
    _require_requestable_platform,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.connections import calls, connect, keys
from daimon.core.connections.agent_use import PRIVATE_ONLY, YOUR_OWN, agent_use, pick
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect import Proposed
from daimon.core.connections.model import Done, Refused
from daimon.core.continuity.continuation import MAX_REQUESTED_WORK, sanitize_requested_work
from daimon.core.credential_requests import CredentialRequestKind
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.turn_origin import origin_place
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import Field

_KEY_NEXT: Final = (
    "Next, ask me to set its shared key in your own conversation with me: "
    "the key is typed into a private form."
)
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
    kind: CredentialRequestKind,
    card: Proposed,
    requested_work: str | None,
) -> str:
    """Post the asker's card, or make the request the web app shows; what to tell them."""
    work = sanitize_requested_work(requested_work, echoes=(agent.name, card.name))
    posted = await _mint_and_post(
        runtime,
        auth,
        kind=kind,
        # The name is what people read; the id and the address find the server again when the
        # card is pressed.
        target=card.name,
        watch_server=None,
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
        changes_agent=kind == "connect" and card.shown.gives and card.shown.standing != "member",
        shown=card.shown,
        own_turn=asking is not None and asking.turn.own,
    )
    if posted.instruction:
        return posted.instruction
    links = await tenant_links(runtime, auth)
    url = None if links is None else links.connection_request(posted.message_id)
    where = "Connections in the web app" if url is None else f"this link: {url}"
    after = _YOU_GO_ON if origin_place(origin) != "dm" else _ASK_AGAIN
    return f"Tell the person to open {where} and finish connecting {card.name} there. {after}"


async def add_connection_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin_context_id: str | None,
    url: str,
    name: str | None,
    agent: str | None,
    expected_ma_agent_id: str | None,
    requested_work: str | None,
) -> str:
    deps, actor, asking = await _asker(runtime, auth)
    if asking is None:
        # A person's own coding tool: no agent asks, and it shows no card.
        outcome = await connect.add_alone(deps, actor, url=url, name=name)
        text = _say(outcome)
        if not isinstance(outcome, Done) or outcome.connection is None:
            return text
        text = f"{text} Its handle is {outcome.connection.key}."
        return f"{text} {_KEY_NEXT}" if outcome.connection.sign_in == "key" else text
    origin = await _own_turn(runtime, auth, origin_context_id)
    target = (
        await _responder(runtime, auth, origin)
        if agent is None
        else await _agent(runtime, auth, agent, expected_ma_agent_id, origin_context_id)
    )
    private = not asking.turn.place.hide_personal
    card = await connect.propose(
        deps,
        actor,
        target,
        url=url,
        name=name,
        conversation=asking.turn.conversation if private else None,
    )
    if isinstance(card, Refused):
        raise ToolError(card.text)
    return await _post(
        runtime,
        auth,
        asking,
        origin,
        target,
        kind="connect",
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
    deps, actor, asking = await _asker(runtime, auth)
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
        kind="connect",
        card=Proposed(conn.name, conn.url, conn.id, connect.key_card(conn)),
        requested_work=requested_work,
    )


async def _given(deps: CallDeps, asking: Asking, name: str) -> ConnectionRow | None:
    """The connection the agent was given and may name where it is asked, by what it calls it."""
    use = await agent_use(
        deps.upstream.sessions, deps.settings, asking.turn, now=deps.upstream.clock()
    )
    if isinstance(use, Refused):
        return None
    reach = pick([r for r in use.usable if r.given], name, missing="")
    return None if isinstance(reach, Refused) else reach.connection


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
    conn = None if asking is None else await _given(deps, asking, connection)
    if conn is None:
        # In a room an agent never names a connection the others there may not have.
        if asking is not None and asking.turn.place.hide_personal:
            raise ToolError(PRIVATE_ONLY)
        conn = (await _entry(deps, actor, connection)).connection
    if sign_out:
        gone = await calls.end_sign_in(deps, actor.person, conn.id)
        return (
            f"You are signed out of {conn.name}."
            if gone
            else f"You were not signed in to {conn.name}."
        )
    shown = await connect.sign_in_card(
        deps, actor, conn, None if asking is None else asking.turn.agent_id
    )
    if isinstance(shown, Refused):
        raise ToolError(shown.text)
    origin = await _own_turn(runtime, auth, origin_context_id)
    return await _post(
        runtime,
        auth,
        asking,
        origin,
        await _responder(runtime, auth, origin),
        kind="connection_sign_in",
        card=Proposed(conn.name, conn.url, conn.id, shown),
        requested_work=requested_work,
    )


def register_connection_form_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def add_connection(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        url: Annotated[str, Field(description="The server's public https address.")],
        origin_context_id: str | None = None,
        name: Annotated[
            str | None, Field(description="Only a name the person chose. Omit it otherwise.")
        ] = None,
        agent: Annotated[
            str | None, Field(description="Another agent to connect it to. Omit it for yourself.")
        ] = None,
        expected_ma_agent_id: ExpectedAgent = None,
        requested_work: RequestedWork = None,
    ) -> str:
        """Connect an MCP server and give it to you, such as "connect Linear and file this bug".
        Daimon asks the server which sign-in it wants, so never ask the person: call this at
        once with the address. In chat it posts one card that only the asker can press. There
        they press once, and enter a key or sign in where the server wants it, never in chat.
        Where they may not decide it, an admin is asked. Pass what they want done as
        requested_work: you go on with it by yourself afterwards. Where a chat shows no card,
        you get a link for the person. From a coding tool it adds the server for the person's
        own use."""
        return await add_connection_impl(
            runtime,
            await _auth(ctx),
            origin_context_id=origin_context_id,
            url=url,
            name=name,
            agent=agent,
            expected_ma_agent_id=expected_ma_agent_id,
            requested_work=requested_work,
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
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

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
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
