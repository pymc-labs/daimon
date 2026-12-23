"""Chat tools for the two things that must never pass through a conversation: a connection's
shared key and a person's sign-in link.

Each posts a card only the asker can use. The key is typed into a private form; the sign-in
link is shown to the asker alone when they press. The rules (who may set a key, who may sign
in) are the core's; the Discord press calls them again as whoever pressed.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Annotated, Final

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._live_asker import Asking
from daimon.adapters.mcp.tools._web_url import tenant_links
from daimon.adapters.mcp.tools.connections import (
    SIGN_IN_HELP,
    Handle,
    _asker,  # pyright: ignore[reportPrivateUsage]
    _entry,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.connections import add_connection_impl as add_impl
from daimon.adapters.mcp.tools.credential_requests import (
    _REPLY_POINTS_AT_THE_FORM,  # pyright: ignore[reportPrivateUsage]
    _mint_and_post,  # pyright: ignore[reportPrivateUsage]
    _require_requestable_platform,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.setup_target import (
    get_web_turn_origin,
    refuse_helper,
    require_turn_origin,
)
from daimon.core.connections import calls, keys
from daimon.core.connections.agent_use import PRIVATE_ONLY, YOUR_OWN, agent_use, pick
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import Refused, SignIn
from daimon.core.credential_requests import CredentialRequestKind
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.stores.connections import ConnectionRow
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import Field

_KEY_NEXT = (
    "Next, ask me to set its shared key in your own conversation with me: "
    "the key is typed into a private form."
)


async def _web_step(runtime: McpRuntime, auth: AuthIdentity, conn: ConnectionRow, step: str) -> str:
    """In web chat the connection's own page does what the card does in chat, so no card is
    posted: the one step for the person, by the page's name, and its link where there is one."""
    links = await tenant_links(runtime, auth)
    url = None if links is None else links.connection(conn.id)
    where = f"{conn.name} under Connections in the web app"
    return f"Tell the person to open {where}{'' if url is None else f' ({url})'} and {step}."


_WEB_STEP: Final[Mapping[CredentialRequestKind, str]] = {
    "connection_key": "set the shared key in its Key row. The key is never typed in chat",
    "connection_sign_in": "press Sign in on its Your sign-in row",
}


async def _post_form(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    kind: CredentialRequestKind,
    conn: ConnectionRow,
    purpose: str,
    origin_context_id: str | None,
) -> str:
    """Post the asker's card for this connection; what to tell them. A web chat gets no
    card (`_web_step`), after the same checks of who is asking."""
    web = await get_web_turn_origin(runtime, auth, origin_context_id)
    if web is not None:
        if not refuse_helper(web).attended:
            raise ToolError(YOUR_OWN)
        return await _web_step(runtime, auth, conn, _WEB_STEP[kind])
    requester = _require_requestable_platform(auth)
    origin = refuse_helper(await require_turn_origin(runtime, auth, origin_context_id))
    if not origin.attended:
        raise ToolError(YOUR_OWN)
    ma_agent = await retrieve_agent(
        runtime.client,
        origin.responder_ma_agent_id,
        scope=resource_scope(tenant_id=str(auth.tenant_id)),
        records=runtime.session_factory,
    )
    await _mint_and_post(
        runtime,
        auth,
        kind=kind,
        # The name is what people read on the button; the id finds the connection again when the
        # card is pressed, never anything typed.
        target=conn.name,
        watch_server=None,
        mcp_server_url=None,
        connection_id=conn.id,
        agent_id=derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=str(ma_agent.id)),
        ma_agent=ma_agent,
        requester_platform_user_id=requester,
        agent_name=ma_agent.name,
        purpose=purpose,
        channel_id=origin.thread_id,
        origin=origin,
        requested_work=None,
        changes_agent=False,
    )
    return _REPLY_POINTS_AT_THE_FORM


async def _key_form(
    runtime: McpRuntime, auth: AuthIdentity, conn: ConnectionRow, origin_context_id: str | None
) -> str:
    return await _post_form(
        runtime,
        auth,
        kind="connection_key",
        conn=conn,
        purpose=f"the shared key for {conn.name}",
        origin_context_id=origin_context_id,
    )


async def add_connection_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    name: str,
    url: str | None,
    sign_in: SignIn,
    signed_server: str | None,
) -> str:
    """Add a connection. One with a shared key leads on to its key: the private form in the
    turn that runs now, where it allows one, else the next step."""
    text, conn, origin = await add_impl(
        runtime, auth, name=name, url=url, sign_in=sign_in, signed_server=signed_server
    )
    if conn is None or conn.sign_in != "key":
        return text
    try:
        return f"{text} {await _key_form(runtime, auth, conn, origin and str(origin.id))}"
    except ToolError:
        return f"{text} {_KEY_NEXT}"


async def set_connection_key_impl(
    runtime: McpRuntime, auth: AuthIdentity, *, connection: str, origin_context_id: str | None
) -> str:
    deps, actor, _ = await _asker(runtime, auth)
    conn = (await _entry(deps, actor, connection)).connection
    if (refusal := keys.key_refusal(deps.changes, actor, conn)) is not None:
        raise ToolError(refusal.text)
    return await _key_form(runtime, auth, conn, origin_context_id)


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
    agent_id = None if asking is None else asking.turn.agent_id
    if (
        refusal := await calls.sign_in_refusal(deps, actor, conn.id, agent_id=agent_id)
    ) is not None:
        raise ToolError(refusal.text)
    return await _post_form(
        runtime,
        auth,
        kind="connection_sign_in",
        conn=conn,
        purpose=f"your sign-in to {conn.name}",
        origin_context_id=origin_context_id,
    )


def register_connection_form_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def add_connection(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        name: str,
        sign_in: Annotated[SignIn, Field(description=SIGN_IN_HELP)],
        url: Annotated[
            str | None,
            Field(description="The server's public https address. Leave it out for signed."),
        ] = None,
        signed_server: Annotated[
            str | None,
            Field(description="For signed: a name from signed_servers in list_connections."),
        ] = None,
    ) -> str:
        """Add a connection for the person's own use, once they confirm on a card. Adding never
        shares it: share it next, which an admin does at once and anyone else asks an admin for.
        A connection with a shared key then asks for the key in a private form in this
        conversation."""
        return await add_connection_impl(
            runtime,
            await _auth(ctx),
            name=name,
            url=url,
            sign_in=sign_in,
            signed_server=signed_server,
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def set_connection_key(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, origin_context_id: str, connection: Handle
    ) -> str:
        """Ask the person for a connection's shared key. Only the person who added the
        connection, or an admin, may; the connection must use a shared key. Posts a card in
        this conversation: only the asker can open its private form, and it expires in 30
        minutes. The key is typed into that form, never into chat or tool arguments, and
        everyone who uses the connection through Daimon then uses it. Where there
        is no card, you get the step for the person on the connection's page. Needs an
        attended conversation."""
        return await set_connection_key_impl(
            runtime, await _auth(ctx), connection=connection, origin_context_id=origin_context_id
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def sign_in_to_connection(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, origin_context_id: str, connection: Handle, sign_out: bool = False
    ) -> str:
        """Sign the person in to a connection that asks each person to sign in, or sign them
        out with sign_out. Signing in posts a card in this conversation for the asker alone:
        when they press it, their private sign-in link is shown only to them and works for ten
        minutes. The link never appears in chat. Signing out is done at once and posts
        nothing. Where there is no card, you get the step for the person on the connection's
        page. Needs an attended conversation."""
        return await sign_in_to_connection_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            sign_out=sign_out,
            origin_context_id=origin_context_id,
        )
