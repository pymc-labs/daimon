"""A person's connections on the hub: their tools, skills and knowledge, for the coding tool.

A connection is an outside server people reach through Daimon; it carries tools, skills and
knowledge. Every use goes through `core.connections.calls`, whose one gate decides first, so
nothing here decides anything: this module only names, lists and forwards.

The hub keeps nothing between requests. Each request rebuilds the person's connections from
their login (`HubIdentity`) and the workspaces that turned the feature on, so a listing and a
later call agree because they read the same state.

Tools are named `<handle>__<tool>`. The handle is the connection's key, or `<key>-<workspace>`
where the person reaches the same key in two workspaces. `find_tools` and `use_tool` are always
listed; above `SEARCH_AFTER` tools they are the only tools listed. Every name resolves whatever
the count, so a coding tool that listed a name keeps it, and a tool that appears later runs with
`use_tool`.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Annotated, Any, Final, cast

from daimon.adapters.mcp.hub.identity import (
    HUB_AUTH_STATE_KEY,
    HubIdentity,
    _hub_auth,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.connections import calls
from daimon.core.connections.access import reachable
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import Offered, Person, Reach
from daimon.core.connections.review import INSTRUCTIONS
from daimon.core.connections.upstream import NeedsSignIn, Refused
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.hub_identity import HubTenant
from daimon.core.stores.connections import ConnectionRow
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_context
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.server.providers import Provider
from fastmcp.server.tasks.config import TaskConfig
from fastmcp.server.transforms.search.bm25 import _BM25Index  # pyright: ignore[reportPrivateUsage]
from fastmcp.tools.base import Tool, ToolResult
from fastmcp.utilities.versions import VersionSpec
from pydantic import Field, JsonValue, PrivateAttr, ValidationError

from mcp.types import CallToolResult, TextContent, ToolAnnotations

#: Above this many offered tools only `find_tools` and `use_tool` are listed by name.
SEARCH_AFTER: Final = 40
#: A coding tool adds its own prefix and many cap the whole name at 64.
NAME_LIMIT: Final = 40
FIND_TOOLS: Final = "find_tools"
USE_TOOL: Final = "use_tool"
_FOUND_AT_MOST: Final = 10
_SEPARATOR: Final = "__"
_INSTRUCTION: Final = (
    "If you have connections, what_can_i_use shows them; "
    "a connection's tool you do not see listed runs with use_tool."
)
#: The hub's own tools for a person's connections. Kept apart from the chat server's
#: capability tools: a name here can also be a chat tool that connections must not gate.
CONNECTION_TOOLS: Final = frozenset(
    {"what_can_i_use", "list_skills", "read_skill", "read_knowledge", FIND_TOOLS, USE_TOOL}
)

_NOT_SHOWN: Final = (
    "A tool your coding tool does not show yet runs with use_tool, by the name given here. "
    "find_tools searches them by what they do."
)

_Work = Callable[[dict[str, Any]], Awaitable[ToolResult]]


@dataclass(frozen=True, slots=True)
class _Scope:
    """One connection the person reaches, in one workspace, under one handle."""

    person: Person
    reach: Reach
    workspace: str
    handle: str

    @property
    def conn(self) -> ConnectionRow:
        return self.reach.connection


@dataclass(frozen=True, slots=True)
class _Entry:
    """A tool the person is offered, under the name the coding tool sees."""

    name: str
    scope: _Scope
    tool: Offered


class _Verbatim(ToolResult):
    """A connection's own answer, sent on exactly as it came."""

    _raw: CallToolResult = PrivateAttr()

    def __init__(self, raw: CallToolResult) -> None:
        super().__init__(content=[TextContent(type="text", text="")])
        self._raw = raw

    def to_mcp_result(self) -> CallToolResult:  # pyright: ignore[reportIncompatibleMethodOverride]
        return self._raw


class _Tool(Tool):
    """A tool whose work is a closure over the person it was built for."""

    task_config: TaskConfig = TaskConfig(mode="forbidden")
    _work: _Work = PrivateAttr()

    def __init__(
        self,
        work: _Work,
        *,
        name: str,
        description: str,
        parameters: dict[str, Any],
        annotations: ToolAnnotations | None = None,
    ) -> None:
        super().__init__(
            name=name, description=description, parameters=parameters, annotations=annotations
        )
        self._work = work

    async def run(self, arguments: dict[str, Any]) -> ToolResult:
        return await self._work(arguments)


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")[:20] or "workspace"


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


def _kind(tool: Offered) -> str:
    return "changes things" if tool.kind == "change" else "reads"


def _annotations(tool: Offered) -> ToolAnnotations:
    return ToolAnnotations(readOnlyHint=tool.kind == "read", destructiveHint=False)


class ConnectionsHub:
    """What the hub offers of connections, rebuilt from the login on every request."""

    def __init__(self, runtime: McpRuntime, deps: CallDeps) -> None:
        self._runtime = runtime
        self.deps = deps

    # --- who and what -------------------------------------------------------------

    async def _on(self, identity: HubIdentity) -> list[HubTenant]:
        """The person's workspaces that turned connections on."""
        settings = self._runtime.settings
        async with self._runtime.session_factory() as session:
            return [
                t
                for t in identity.tenants
                if (
                    await feature_in(
                        session,
                        settings,
                        FeaturePlace(t.tenant_id, identity.platform),
                        "connections",
                    )
                ).on
            ]

    async def any_on(self, identity: HubIdentity) -> bool:
        return bool(await self._on(identity))

    async def scopes(self, identity: HubIdentity) -> list[_Scope]:
        """Every connection the person reaches, in every workspace with the feature on."""
        tenants = await self._on(identity)
        now = self.deps.upstream.clock()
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
        reaches = await asyncio.gather(
            *(reachable(self.deps.upstream.sessions, p, now=now) for p in people)
        )
        found = [
            (tenant, person, reach)
            for tenant, person, group in zip(tenants, people, reaches, strict=True)
            for reach in group
        ]
        handles = _handles([(tenant, reach.connection) for tenant, _, reach in found])
        return [
            _Scope(person, reach, tenant.workspace_name, handle)
            for (tenant, person, reach), handle in zip(found, handles, strict=True)
        ]

    async def _offered(self, scope: _Scope) -> list[Offered]:
        listed = await calls.list_tools(self.deps, scope.person, scope.reach)
        if isinstance(listed, NeedsSignIn | Refused):
            return []
        return sorted(listed, key=lambda t: t.name)

    def _entries(self, scope: _Scope, offered: Sequence[Offered]) -> list[_Entry]:
        return [_Entry(_tool_name(scope.handle, t.name), scope, t) for t in offered]

    async def catalogue(self, scopes: Sequence[_Scope]) -> list[_Entry]:
        """Every tool offered across `scopes`, with the names the coding tool sees."""
        groups = await asyncio.gather(*(self._offered(s) for s in scopes))
        return [e for s, g in zip(scopes, groups, strict=True) for e in self._entries(s, g)]

    async def find(
        self, identity: HubIdentity, name: str
    ) -> tuple[_Scope, str, Offered | None] | None:
        """The connection a tool name points at and the tool's own name. A name that points
        at a connection but at no offered tool still resolves, to the tool as spelled, so the
        gate refuses and records it; only a name of no connection of theirs is None."""
        scopes = [s for s in await self.scopes(identity) if _points_at(s.handle, name)]
        for scope in scopes:
            for entry in self._entries(scope, await self._offered(scope)):
                if entry.name == name:
                    return scope, entry.tool.name, entry.tool
        spelled = next((s for s in scopes if name.startswith(f"{s.handle}{_SEPARATOR}")), None)
        if spelled is None:
            return None
        return spelled, name[len(spelled.handle) + len(_SEPARATOR) :], None

    # --- tools --------------------------------------------------------------------

    async def _use(self, scope: _Scope, tool: str, arguments: dict[str, Any]) -> ToolResult:
        done = await calls.call(self.deps, scope.person, scope.conn.key, tool, arguments)
        if isinstance(done, Refused):
            raise ToolError(done.text)
        try:
            return _Verbatim(CallToolResult.model_validate(done))
        except ValidationError as err:
            raise ToolError(f"{scope.conn.name} sent an answer that cannot be shown here.") from err

    def _connection_tool(
        self, scope: _Scope, name: str, tool: str, offered: Offered | None
    ) -> Tool:
        async def work(arguments: dict[str, Any]) -> ToolResult:
            return await self._use(scope, tool, arguments)

        return _Tool(
            work,
            name=name,
            description=offered.description if offered else "",
            parameters=offered.schema if offered else {"type": "object"},
            annotations=_annotations(offered) if offered else None,
        )

    def _search_tools(self, identity: HubIdentity) -> list[Tool]:
        async def find_tools(arguments: dict[str, Any]) -> ToolResult:
            query = str(arguments.get("query", ""))
            entries = await self.catalogue(await self.scopes(identity))
            index = _BM25Index()
            index.build([f"{e.name} {e.tool.description}" for e in entries])
            hits = [entries[i] for i in index.query(query, _FOUND_AT_MOST)]
            if not hits:
                return ToolResult(content="No tool matches. Try other words.")
            return ToolResult(content="\n\n".join(_described(e) for e in hits))

        async def use_tool(arguments: dict[str, Any]) -> ToolResult:
            found = await self.find(identity, str(arguments.get("name", "")))
            if found is None:
                raise ToolError("No such tool. Call find_tools to look for one.")
            given: object = arguments.get("arguments")
            taken = cast("dict[str, Any]", given) if isinstance(given, dict) else {}
            return await self._use(found[0], found[1], taken)

        return [
            _Tool(
                find_tools,
                name=FIND_TOOLS,
                description=(
                    "Search the tools of your connections by what you want to do. "
                    "Each match shows its name and what it takes; run it with use_tool."
                ),
                parameters={
                    "type": "object",
                    "properties": {
                        "query": {"type": "string", "description": "What you want to do"}
                    },
                    "required": ["query"],
                },
                annotations=ToolAnnotations(readOnlyHint=True),
            ),
            _Tool(
                use_tool,
                name=USE_TOOL,
                description=(
                    "Run a tool of your connections by its name, as what_can_i_use or "
                    "find_tools shows it. Use it for a tool you do not see listed."
                ),
                parameters={
                    "type": "object",
                    "properties": {
                        "name": {"type": "string", "description": "The tool's name"},
                        "arguments": {"type": "object", "description": "What the tool takes"},
                    },
                    "required": ["name"],
                },
            ),
        ]

    async def tools(self, identity: HubIdentity) -> list[Tool]:
        """What the coding tool is listed: the two search tools, and each offered tool unless
        there are more than `SEARCH_AFTER`."""
        search = self._search_tools(identity)
        entries = await self.catalogue(await self.scopes(identity))
        if len(entries) > SEARCH_AFTER:
            return search
        return [
            *search,
            *(self._connection_tool(e.scope, e.name, e.tool.name, e.tool) for e in entries),
        ]

    async def tool(self, identity: HubIdentity, name: str) -> Tool | None:
        """A tool by name, whatever the count. A direct name reads its own connection only."""
        if name in (FIND_TOOLS, USE_TOOL):
            return next(t for t in self._search_tools(identity) if t.name == name)
        found = await self.find(identity, name)
        if found is None:
            return None
        scope, tool, offered = found
        return self._connection_tool(scope, name, tool, offered)

    # --- the overview, skills and knowledge ---------------------------------------

    async def _overview(self, scope: _Scope) -> str:
        conn, deps = scope.conn, self.deps
        head = f"- {conn.name} ({scope.handle})"
        if conn.paused:
            return f"{head}: paused, so nothing can be used for now."
        tools, skills, knowledge = await asyncio.gather(
            calls.list_tools(deps, scope.person, scope.reach),
            calls.list_skills(deps, scope.person, scope.reach),
            calls.list_knowledge(deps, scope.person, scope.reach),
        )
        for outcome in (tools, skills, knowledge):
            if isinstance(outcome, NeedsSignIn):
                link = await calls.sign_in_link(deps, scope.person, conn)
                how = (
                    f"open {link}, then ask again"
                    if link
                    else "whoever runs Daimon has to finish setting up sign-in"
                )
                return (
                    f"{head}: sign in first; {how}. "
                    "After that, run its tools with use_tool if your coding tool lacks them."
                )
            if isinstance(outcome, Refused):
                return f"{head}: {outcome.text}"
        assert not isinstance(tools, NeedsSignIn | Refused)
        assert not isinstance(skills, NeedsSignIn | Refused)
        assert not isinstance(knowledge, NeedsSignIn | Refused)
        lines = [head]
        entries = self._entries(scope, sorted(tools, key=lambda t: t.name))
        if entries:
            shown = ", ".join(f"{e.name} ({_kind(e.tool)})" for e in entries)
            lines.append(f"  Tools: {shown}")
        if skills:
            lines.append(
                "  Skills: " + ", ".join(_skill_line(s.name, s.frontmatter) for s in skills)
            )
        if knowledge:
            lines.append("  Knowledge: " + ", ".join(f"{name} ({uri})" for name, uri in knowledge))
        if said := await calls.instructions(deps, scope.person, scope.reach):
            lines.append(f"  {INSTRUCTIONS}: {said}")
        if len(lines) == 1:
            lines[0] += ": nothing to use yet."
        return "\n".join(lines)

    async def what_can_i_use(self, identity: HubIdentity) -> str:
        scopes = await self.scopes(identity)
        if not scopes:
            return (
                "No connections are available to you. Ask an admin to share one, "
                "or ask Daimon in chat to add one. "
                "Daimons you can talk to are listed by list_daimons."
            )
        parts: list[str] = []
        for workspace in dict.fromkeys(s.workspace for s in scopes):
            mine = [s for s in scopes if s.workspace == workspace]
            blocks = await asyncio.gather(*(self._overview(s) for s in mine))
            parts.append("\n".join([workspace, *blocks]))
        parts.append(_NOT_SHOWN)
        parts.append("Daimons you can talk to are listed by list_daimons.")
        return "\n\n".join(parts)

    async def list_skills(self, identity: HubIdentity) -> str:
        scopes = await self.scopes(identity)
        found = await asyncio.gather(
            *(calls.list_skills(self.deps, s.person, s.reach) for s in scopes)
        )
        lines = [
            f"{s.handle}: {_skill_line(skill.name, skill.frontmatter)}"
            for s, skills in zip(scopes, found, strict=True)
            if not isinstance(skills, NeedsSignIn | Refused)
            for skill in skills
        ]
        return "\n".join(lines) or "No skills are available. Call what_can_i_use to see why."

    async def scope_of(self, identity: HubIdentity, handle: str) -> _Scope:
        scopes = await self.scopes(identity)
        found = next((s for s in scopes if s.handle == handle), None)
        if found is None:
            raise ToolError("You have no such connection. Call what_can_i_use to see yours.")
        return found


def _described(entry: _Entry) -> str:
    schema = entry.tool.schema
    return (
        f"{entry.name} ({_kind(entry.tool)})\n{entry.tool.description}\nTakes: {json.dumps(schema)}"
    ).strip()


def _skill_line(name: str, frontmatter: Mapping[str, JsonValue]) -> str:
    description = frontmatter.get("description")
    return f"{name} ({description})" if isinstance(description, str) and description else name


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
    """Lists the fixed connection tools only to someone with a workspace that turned
    connections on. A call elsewhere finds nothing to use."""

    def __init__(self, hub: ConnectionsHub) -> None:
        self._hub = hub

    async def on_list_tools(  # pyright: ignore[reportIncompatibleMethodOverride]
        self, context: MiddlewareContext[Any], call_next: CallNext[Any, Sequence[Tool]]
    ) -> Sequence[Tool]:
        tools = await call_next(context)
        ctx = context.fastmcp_context
        identity = await ctx.get_state(HUB_AUTH_STATE_KEY) if ctx is not None else None
        if isinstance(identity, HubIdentity) and not await self._hub.any_on(identity):
            return [t for t in tools if t.name not in CONNECTION_TOOLS]
        return tools


def register_connection_tools(mcp: FastMCP, hub: ConnectionsHub) -> None:
    """The fixed tools, the provider and the instruction sentence."""
    mcp.add_provider(ConnectionsProvider(hub))
    mcp.add_middleware(ConnectionsListMiddleware(hub))

    @mcp.tool
    async def what_can_i_use(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        """Show the connections you can use, workspace by workspace: their tools (and which
        change things), skills, knowledge and server instructions, and where you must sign in
        first."""
        return await hub.what_can_i_use(await _hub_auth(ctx))

    @mcp.tool
    async def list_skills(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        """List the skills of your connections. Read one with read_skill."""
        return await hub.list_skills(await _hub_auth(ctx))

    @mcp.tool
    async def read_skill(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Annotated[str, Field(description="The connection, as what_can_i_use shows it")],
        skill: Annotated[str, Field(description="The skill's name")],
        path: Annotated[
            str | None, Field(description="A file of the skill; its main file if empty")
        ] = None,
    ) -> str:
        """Read a skill of a connection: its main file, or another file by its path."""
        scope = await hub.scope_of(await _hub_auth(ctx), connection)
        done = await calls.read_skill(hub.deps, scope.person, scope.conn.key, skill, path)
        if isinstance(done, Refused):
            raise ToolError(done.text)
        return done

    @mcp.tool
    async def read_knowledge(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Annotated[str, Field(description="The connection, as what_can_i_use shows it")],
        uri: Annotated[str, Field(description="The address of the knowledge, as listed")],
    ) -> str:
        """Read a piece of a connection's knowledge by its address."""
        scope = await hub.scope_of(await _hub_auth(ctx), connection)
        done = await calls.read_knowledge(hub.deps, scope.person, scope.conn.key, uri)
        if isinstance(done, Refused):
            raise ToolError(done.text)
        return done


INSTRUCTION: Final = _INSTRUCTION

__all__ = [
    "CONNECTION_TOOLS",
    "INSTRUCTION",
    "NAME_LIMIT",
    "SEARCH_AFTER",
    "ConnectionsHub",
    "ConnectionsListMiddleware",
    "ConnectionsProvider",
    "register_connection_tools",
]
