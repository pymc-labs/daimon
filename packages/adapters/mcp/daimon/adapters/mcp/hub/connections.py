"""A person's connections on the hub: who is asking, in which workspaces, for the shared tools
(`connection_tools`), each connection's own tools by name, adding one, and the person's yes to one
that somebody else shared.

The hub keeps nothing between requests. Each request rebuilds the person's connections from
their login (`HubIdentity`) and the workspaces that turned the feature on, so a listing and a
later call agree because they read the same state.

A connection's own tools are named `<handle>__<tool>`. The handle is the connection's key, or
`<key>-<workspace>` where the person reaches the same key in two workspaces. Above `SEARCH_AFTER`
tools only the shared tools are listed. Every name resolves whatever the count, so a coding tool
that listed a name keeps it.
"""

from __future__ import annotations

import asyncio
import hashlib
import re
from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from typing import Annotated, Any, Final

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.connection_tools import (
    CHANGES,
    HUB_NOTE,
    NONE,
    NONE_TO_ADD,
    READS,
    Connection,
    Found,
    register_connection_tools,
    run,
)
from daimon.adapters.mcp.hub.identity import (
    HUB_AUTH_STATE_KEY,
    HubIdentity,
    _hub_auth,  # pyright: ignore[reportPrivateUsage]
    workspaces_now,
)
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._hub_labels import HUB_LABELS
from daimon.adapters.mcp.tools.connection_forms import add_connection_impl
from daimon.adapters.mcp.tools.hub import _auth_for  # pyright: ignore[reportPrivateUsage]
from daimon.core.capability_tools import CAPABILITY_TOOLS
from daimon.core.connections import approval
from daimon.core.connections.access import reached
from daimon.core.connections.agent_use import SPACES_UNREAD
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import Offered, Person, Refused
from daimon.core.connections.sign_in import how_to_sign_in
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.hub_identity import HubTenant
from daimon.core.panel_audit import PanelOutcome, record_panel_write
from daimon.core.stores.connections import ConnectionRow
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_context
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.server.providers import Provider
from fastmcp.server.tasks.config import TaskConfig
from fastmcp.tools.base import Tool, ToolResult
from fastmcp.utilities.versions import VersionSpec
from pydantic import Field, PrivateAttr

from mcp.types import ToolAnnotations

#: Above this many offered tools a connection's own are not listed by name.
SEARCH_AFTER: Final = 40
#: A coding tool adds its own prefix and many cap the whole name at 64.
NAME_LIMIT: Final = 40
_SEPARATOR: Final = "__"
_OFF: Final = "Connections are off here. Ask an admin."
_GUEST: Final = "Guests from another organisation can't add connections here."

_ADDS: Final = frozenset({"add_connection"})

_Work = Callable[[dict[str, Any]], Awaitable[ToolResult]]


@dataclass(frozen=True, slots=True)
class _Entry:
    """A tool the person is offered, under the name the coding tool sees."""

    name: str
    connection: Connection
    tool: Offered


class _Tool(Tool):
    """A tool whose work is a closure over the person it was built for."""

    task_config: TaskConfig = TaskConfig(mode="forbidden")
    _work: _Work = PrivateAttr()

    def __init__(self, work: _Work, **fields: Any) -> None:  # noqa: ANN401 - Tool's own fields
        super().__init__(**fields)
        self._work = work

    async def run(self, arguments: dict[str, Any]) -> ToolResult:
        return await self._work(arguments)


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")[:20] or "workspace"


def _listed(tenant: HubTenant) -> str:
    return f"{tenant.workspace_name} ({tenant.workspace_id})"


def _called(tenant: HubTenant) -> set[str]:
    """What a person or their coding tool may call a workspace."""
    names = (tenant.workspace_name, tenant.workspace_id, _listed(tenant))
    return {name.casefold() for name in names}


def _handles(found: Sequence[tuple[HubTenant, ConnectionRow]]) -> list[str]:
    """One handle per connection: its key, made apart by workspace where two share a key."""
    keys = Counter(conn.key for _, conn in found)
    taken: set[str] = set()
    handles: list[str] = []
    for tenant, conn in found:
        base = conn.key if keys[conn.key] == 1 else f"{conn.key}-{_slug(tenant.workspace_name)}"
        handle, n = base, 2
        while handle in taken:
            handle, n = f"{base}-{n}", n + 1
        taken.add(handle)
        handles.append(handle)
    return handles


def _tool_name(handle: str, tool: str) -> str:
    """`<handle>__<tool>` as a name every coding tool takes: letters, digits, `_` and `-`,
    at most `NAME_LIMIT`. A name that had to change (cut, or a character swapped) ends in a
    short hash of the whole, so it is the same in every listing and never depends on order."""
    whole = f"{handle}{_SEPARATOR}{tool}"
    name = re.sub(r"[^A-Za-z0-9_-]", "_", whole)
    if name == whole and len(name) <= NAME_LIMIT:
        return name
    return f"{name[: NAME_LIMIT - 9]}-{hashlib.sha256(whole.encode()).hexdigest()[:8]}"


def _points_at(handle: str, name: str) -> bool:
    """Whether `name` may be a tool of `handle`. A cut name keeps only the start of a long
    handle, so more than one connection can match; the listings then tell them apart."""
    prefix = f"{handle}{_SEPARATOR}"
    return name.startswith(prefix) or (
        len(prefix) > NAME_LIMIT - 9 and name.startswith(prefix[: NAME_LIMIT - 9])
    )


class ConnectionsHub:
    """What the hub offers of connections, rebuilt from the login on every request."""

    def __init__(self, runtime: McpRuntime, deps: CallDeps) -> None:
        self._runtime = runtime
        self._deps = deps

    async def _on(self, identity: HubIdentity, *, guests: bool = True) -> list[HubTenant]:
        """The person's workspaces that turned connections on; without `guests`, those where
        they can add one."""
        settings = self._runtime.settings
        async with self._runtime.session_factory() as session:
            return [
                t
                for t in await workspaces_now(session, identity, guests=guests)
                if (
                    await feature_in(
                        session,
                        settings,
                        FeaturePlace(t.tenant_id, identity.platform),
                        "connections",
                    )
                ).on
            ]

    async def hidden(self, identity: HubIdentity) -> frozenset[str]:
        """The fixed tools with nothing to do for this person."""
        if not await self._on(identity):
            return CAPABILITY_TOOLS["connections"]
        return frozenset() if await self._on(identity, guests=False) else _ADDS

    async def connections(self, identity: HubIdentity) -> list[Connection]:
        """Every connection the person reaches, in every workspace with the feature on."""
        return (await self._reached(identity))[0]

    async def _reached(self, identity: HubIdentity) -> tuple[list[Connection], bool]:
        """`connections`, and whether some may be missing for now (`Reached.spaces_unread`)."""
        tenants = await self._on(identity)
        now = self._deps.upstream.clock()
        people = [
            Person(
                t.tenant_id,
                t.account_id,
                identity.platform,
                identity.platform_user_id,
                t.workspace_id,
            )
            for t in tenants
        ]
        groups = await asyncio.gather(
            *(reached(self._deps.upstream.sessions, p, now=now) for p in people)
        )
        found = [
            (tenant, person, reach)
            for tenant, person, group in zip(tenants, people, groups, strict=True)
            for reach in group.reaches
        ]
        handles = _handles([(tenant, reach.connection) for tenant, _, reach in found])
        mine = [
            Connection(self._deps, person, reach, handle, tenant.workspace_name)
            for (tenant, person, reach), handle in zip(found, handles, strict=True)
        ]
        return mine, any(group.spaces_unread for group in groups)

    async def look(self, ctx: Context) -> Found:
        """Who is asking, for the shared tools."""
        identity = await _hub_auth(ctx)
        mine, unread = await self._reached(identity)
        empty = NONE if mine or await self._on(identity, guests=False) else NONE_TO_ADD
        if unread:
            notes = (SPACES_UNREAD, HUB_NOTE)
            return Found(mine, missing=SPACES_UNREAD, empty=empty, notes=notes)
        return Found(mine, empty=empty, notes=(HUB_NOTE,))

    async def add(self, ctx: Context, *, url: str, name: str | None, workspace: str | None) -> str:
        """Add a server for the person alone, in the one workspace they have or name."""
        identity = await _hub_auth(ctx)
        tenants = await self._on(identity, guests=False)
        if not tenants:
            raise ToolError(_GUEST if await self._on(identity) else _OFF)
        named = tenants
        if workspace is not None:
            wanted = workspace.strip().casefold()
            named = [t for t in tenants if wanted in _called(t)]
        if len(named) != 1:
            has = ", ".join(_listed(t) for t in named or tenants)
            raise ToolError(
                f"Ask the person where to add it, then name that as `workspace`: {has}."
            )
        auth = await _auth_for(self._runtime, identity, named[0], None)
        try:
            said = await add_connection_impl(
                self._runtime, auth, origin_context_id=None, url=url, name=name, requested_work=None
            )
        except ToolError:
            await self._record_add(auth, "denied", "add:refused")
            raise
        await self._record_add(auth, "allowed", "add:done")
        return said

    async def use(self, ctx: Context, *, connection: str, stop: bool) -> str:
        """Keep the person's yes to a connection and show what it holds, or end the yes. The app
        has no card of ours: the person answers its question about this call. A sign-in of their
        own is a yes already, so where one is needed they only get its link."""
        found = await (await self.look(ctx)).find(connection)
        person, reach = found.caller, found.reach
        assert isinstance(person, Person), "a login is a person"
        if not stop and reach.needs_yes and reach.connection.sign_in == "person":
            return await how_to_sign_in(self._deps, person, reach)
        decide, upstream = approval.stop if stop else approval.approve, self._deps.upstream
        done = await decide(upstream.sessions, person, reach.connection.id, now=upstream.clock())
        if isinstance(done, Refused):
            raise ToolError(done.text)
        if stop:
            return done.text
        opened = replace(found, reach=replace(reach, needs_yes=False))
        return f"{done.text}\n\n{await opened.overview()}"

    async def _record_add(self, auth: AuthIdentity, outcome: PanelOutcome, reason: str) -> None:
        """As the web app records its own adds."""
        assert auth.platform is not None and auth.platform_user_id is not None, "a sign-in has both"
        await record_panel_write(
            self._runtime.session_factory,
            tenant_id=auth.tenant_id,
            platform=auth.platform,
            platform_user_id=auth.platform_user_id,
            op="connection_change",
            outcome=outcome,
            reason=reason,
        )

    # --- each connection's own tools ----------------------------------------------

    async def _entries(self, connection: Connection) -> list[_Entry]:
        offered = await connection.tools()
        return [_Entry(_tool_name(connection.handle, t.name), connection, t) for t in offered]

    async def tools(self, identity: HubIdentity) -> list[Tool]:
        """Each offered tool, unless there are more than `SEARCH_AFTER`."""
        groups = await asyncio.gather(*(self._entries(c) for c in await self.connections(identity)))
        entries = [entry for group in groups for entry in group]
        if len(entries) > SEARCH_AFTER:
            return []
        return [_direct(e.connection, e.name, e.tool.name, e.tool) for e in entries]

    async def tool(self, identity: HubIdentity, name: str) -> Tool | None:
        """The tool a name points at, whatever the count, reading its own connection only. A
        name that points at a connection but at no offered tool still resolves, to the tool as
        spelled, so the gate refuses and records it; only a name of no connection of theirs is
        None."""
        near = [c for c in await self.connections(identity) if _points_at(c.handle, name)]
        for connection in near:
            for entry in await self._entries(connection):
                if entry.name == name:
                    return _direct(connection, name, entry.tool.name, entry.tool)
        spelled = next((c for c in near if name.startswith(f"{c.handle}{_SEPARATOR}")), None)
        if spelled is None:
            return None
        return _direct(spelled, name, name[len(spelled.handle) + len(_SEPARATOR) :], None)


def _labels(offered: Offered | None) -> ToolAnnotations:
    """How an app is told to treat the tool. A change always says it is one; with full access it
    carries beside that only what its own server said, and one that asks first is marked so an
    app asks."""
    if offered is None or (not offered.reads and offered.level != "full"):
        return CHANGES
    if offered.reads:
        return READS
    said = {
        key: hint
        for key in ("destructiveHint", "idempotentHint", "openWorldHint")
        if isinstance(hint := offered.hints.get(key), bool)
    }
    return ToolAnnotations.model_validate({**said, "readOnlyHint": False})


def _direct(connection: Connection, name: str, tool: str, offered: Offered | None) -> Tool:
    async def work(arguments: dict[str, Any]) -> ToolResult:
        return await run(connection, tool, arguments, "direct")

    return _Tool(
        work,
        name=name,
        description=offered.description if offered else "",
        parameters=offered.schema if offered else {"type": "object"},
        annotations=_labels(offered),
    )


class ConnectionsProvider(Provider):
    """The connection tools of whoever is calling, from the hub identity of this request."""

    def __init__(self, hub: ConnectionsHub) -> None:
        super().__init__()
        self._hub = hub

    async def _identity(self) -> HubIdentity | None:
        identity = await get_context().get_state(HUB_AUTH_STATE_KEY)
        return identity if isinstance(identity, HubIdentity) else None

    async def _list_tools(self) -> Sequence[Tool]:
        identity = await self._identity()
        return await self._hub.tools(identity) if identity else []

    async def _get_tool(self, name: str, version: VersionSpec | None = None) -> Tool | None:
        identity = await self._identity()
        return await self._hub.tool(identity, name) if identity else None


class ConnectionsListMiddleware(Middleware):
    """Lists the fixed connection tools only to someone they can do something for. A call
    elsewhere finds nothing to use."""

    def __init__(self, hub: ConnectionsHub) -> None:
        self._hub = hub

    async def on_list_tools(  # pyright: ignore[reportIncompatibleMethodOverride]
        self, context: MiddlewareContext[Any], call_next: CallNext[Any, Sequence[Tool]]
    ) -> Sequence[Tool]:
        tools = await call_next(context)
        ctx = context.fastmcp_context
        identity = await ctx.get_state(HUB_AUTH_STATE_KEY) if ctx is not None else None
        if not isinstance(identity, HubIdentity):
            return tools
        hidden = await self._hub.hidden(identity)
        return [t for t in tools if t.name not in hidden]


def register_hub_connections(mcp: FastMCP, hub: ConnectionsHub) -> None:
    """The shared tools for whoever logged in, each connection's own, adding one and the yes."""
    register_connection_tools(mcp, hub.look, app=True)

    @mcp.tool(annotations=HUB_LABELS["add_connection"])
    async def add_connection(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        url: Annotated[str, Field(description="The server's public https address.")],
        name: Annotated[
            str | None, Field(description="Only a name the person chose. Omit it otherwise.")
        ] = None,
        workspace: Annotated[
            str | None, Field(description="Only where the person has more than one workspace.")
        ] = None,
    ) -> str:
        """Connect an MCP server to Daimon for the person alone, such as "connect Linear to
        Daimon". Daimon asks the server which sign-in it wants, so never ask the person for one,
        and never take a key here. Its tools then work from this app and in Daimon's chats. To
        share it with others, they ask Daimon in chat."""
        return await hub.add(ctx, url=url, name=name, workspace=workspace)

    @mcp.tool(annotations=HUB_LABELS["use_my_connections"])
    async def use_my_connections(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Annotated[str, Field(description="The connection, as what_can_i_use shows it")],
        stop: bool = False,
    ) -> str:
        """Start to use a connection somebody else shared with the person. Ask the person first,
        say who shared it, and call this only once they said yes. Their yes counts everywhere,
        in every coding tool, chat and task of theirs, until they stop it, so they are asked
        once. You get what the connection holds, or a sign-in link for the person where they
        need their own account.

        With `stop`, end their yes when they ask for that. The next use asks them again."""
        return await hub.use(ctx, connection=connection, stop=stop)

    mcp.add_provider(ConnectionsProvider(hub))
    mcp.add_middleware(ConnectionsListMiddleware(hub))


__all__ = [
    "NAME_LIMIT",
    "SEARCH_AFTER",
    "ConnectionsHub",
    "ConnectionsListMiddleware",
    "ConnectionsProvider",
    "register_hub_connections",
]
