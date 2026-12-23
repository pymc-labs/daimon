"""The tools for a person's connections, one set for a Daimon agent and for a coding tool.

A connection is an outside server people reach through Daimon; it carries tools, skills and
knowledge. The names, descriptions, inputs and answers of these tools are here and nowhere
else. Each side registers them with a `Look`, which says who is asking and what they may use
where they are; every use then goes through `core.connections.calls`, whose one gate decides,
so nothing here decides anything.

Nothing is kept between requests: a list and a later call agree because both read the same state.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Annotated, Any, Final, Protocol

from daimon.core.connections import calls
from daimon.core.connections.agent_use import UNKNOWN
from daimon.core.connections.calls import CallDeps, Caller, Result
from daimon.core.connections.decide import Via
from daimon.core.connections.model import Offered, Reach
from daimon.core.connections.review import INSTRUCTIONS
from daimon.core.connections.upstream import NeedsSignIn, Refused
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.transforms.search.bm25 import _BM25Index  # pyright: ignore[reportPrivateUsage]
from fastmcp.tools.base import ToolResult
from pydantic import Field, JsonValue, PrivateAttr, ValidationError

from mcp.types import CallToolResult, TextContent, ToolAnnotations

CONNECTION_TOOLS: Final = frozenset(
    {"what_can_i_use", "find_tools", "use_tool", "make_change", "read_skill", "read_knowledge"}
)
READS: Final = ToolAnnotations(readOnlyHint=True)
CHANGES: Final = ToolAnnotations(readOnlyHint=False, destructiveHint=True)

HUB_INSTRUCTION: Final = (
    "If you have connections, what_can_i_use shows them; a connection's tool you do not see "
    "listed runs with use_tool, or with make_change if it changes something."
)
#: The line a coding tool's list ends with.
HUB_NOTE: Final = "Daimons you can talk to are listed by list_daimons."
NONE: Final = (
    "No connections are available to you. Ask an admin to share one, "
    "or ask Daimon in chat to add one."
)
_HOW: Final = (
    "Run a tool that reads with use_tool, and any other with make_change. "
    "find_tools searches them by what they do."
)
_FOUND_AT_MOST: Final = 10


class Source(Protocol):
    """One server in the list: a `Connection`, or a company data server (`Company`)."""

    @property
    def names(self) -> tuple[str, ...]:
        """What the caller may call it, besides `handle`."""
        ...

    @property
    def handle(self) -> str:
        """The one name that is only its own in this list."""
        ...

    @property
    def workspace(self) -> str:
        """The heading it is listed under; empty where the caller is in one workspace."""
        ...

    async def overview(self) -> str: ...

    async def tools(self) -> list[Offered]:
        """The tools the caller may run now; none where the server cannot be asked."""
        ...

    async def call(self, tool: str, arguments: Mapping[str, JsonValue], via: Via) -> Result: ...

    async def read_skill(self, skill: str, path: str | None) -> str: ...

    async def read_knowledge(self, uri: str) -> str: ...


class Company(Protocol):
    """The company data servers where the caller is. Their own rules decide who may know of
    one, once per request, so none is among `Found.sources` until it is asked for."""

    async def shown(self, found: Found) -> Found:
        """`found` with the servers the caller may read now, for a list or a search."""
        ...

    def named(self, handle: str) -> Source | None:
        """The server with that handle, undecided: each use of it is decided by itself, and
        answers `Found.missing` to a caller who may read nothing there."""
        ...


@dataclass(frozen=True, slots=True)
class Found:
    """What the caller may use here. `missing` answers a name that is not among `sources`, the
    same for one hidden here and one that does not exist; `empty` is said where there are none,
    and `notes` end every list, whatever was found."""

    sources: Sequence[Source]
    missing: str = UNKNOWN
    empty: str = NONE
    notes: tuple[str, ...] = ()
    company: Company | None = None

    async def listed(self) -> Found:
        """This, with the company data the caller may read."""
        return self if self.company is None else await self.company.shown(self)


Look = Callable[[Context], Awaitable[Found]]
"""Who is asking and where, as Daimon knows it and never from the tool's input. Raises
`ToolError` where nothing may be used at all."""


@dataclass(frozen=True, slots=True)
class Connection:
    """One connection `caller` reaches."""

    deps: CallDeps
    caller: Caller
    reach: Reach
    handle: str
    workspace: str = ""

    @property
    def names(self) -> tuple[str, ...]:
        return (self.reach.connection.name, self.reach.connection.key)

    async def tools(self) -> list[Offered]:
        listed = await calls.list_tools(self.deps, self.caller, self.reach)
        return sorted(listed, key=lambda t: t.name) if isinstance(listed, list) else []

    async def call(self, tool: str, arguments: Mapping[str, JsonValue], via: Via) -> Result:
        key = self.reach.connection.key
        return _ran(await calls.call(self.deps, self.caller, key, tool, arguments, via=via))

    async def read_skill(self, skill: str, path: str | None) -> str:
        key = self.reach.connection.key
        return _ran(await calls.read_skill(self.deps, self.caller, key, skill, path))

    async def read_knowledge(self, uri: str) -> str:
        key = self.reach.connection.key
        return _ran(await calls.read_knowledge(self.deps, self.caller, key, uri))

    async def overview(self) -> str:
        """What it holds. A part that could not be read never hides the others."""
        use, conn = (self.deps, self.caller, self.reach), self.reach.connection
        head = f"- {conn.name} ({self.handle})"
        if conn.paused:
            return f"{head}: paused, so nothing can be used for now."
        tools, skills, knowledge = await asyncio.gather(
            calls.list_tools(*use), calls.list_skills(*use), calls.list_knowledge(*use)
        )
        lines: list[str] = []
        if isinstance(tools, list):
            if tools:
                shown = (f"{t.name} ({_kind(t)})" for t in sorted(tools, key=lambda t: t.name))
                lines.append(f"  Tools: {', '.join(shown)}")
            if said := await calls.instructions(*use):
                lines.append(f"  {INSTRUCTIONS}: {said}")
        if isinstance(skills, list) and skills:
            shown = (_skill_line(s.name, s.frontmatter) for s in skills)
            lines.append(f"  Skills: {', '.join(shown)}")
        if isinstance(knowledge, list) and knowledge:
            shown = (f"{name} ({uri})" for name, uri in knowledge)
            lines.append(f"  Knowledge: {', '.join(shown)}")
        parts = (tools, skills, knowledge)
        if any(isinstance(part, NeedsSignIn) for part in parts):
            head += f": {await calls.how_to_sign_in(self.deps, self.caller, conn)}"
        elif why := dict.fromkeys(part.text for part in parts if isinstance(part, Refused)):
            head += f": {' '.join(why)}"
        elif not lines:
            head += ": nothing to use yet."
        return "\n".join([head, *lines])


def _ran[T](done: T | Refused) -> T:
    if isinstance(done, Refused):
        raise ToolError(done.text)
    return done


def _kind(tool: Offered) -> str:
    if tool.kind == "change":
        return "changes things"
    return "reads" if tool.reviewed else "not checked yet"


def _skill_line(name: str, frontmatter: Mapping[str, JsonValue]) -> str:
    description = frontmatter.get("description")
    return f"{name} ({description})" if isinstance(description, str) and description else name


def _pick(found: Found, named: str) -> Source:
    """The connection the caller names. Its handle is its own; a name or key that is not only
    one connection's is refused, never guessed."""
    if own := next((s for s in found.sources if s.handle == named), None):
        return own
    wanted = named.strip().casefold()
    match [s for s in found.sources if wanted in (name.casefold() for name in s.names)]:
        case []:
            # Last, so an answer never tells that company data has a connection's name too.
            if found.company is not None and (company := found.company.named(named)):
                return company
            raise ToolError(found.missing)
        case [one]:
            return one
        case many:
            handles = ", ".join(s.handle for s in many)
            raise ToolError(f"More than one connection has that name. Use one of: {handles}.")


class _Verbatim(ToolResult):
    """A connection's own answer, sent on exactly as it came."""

    _raw: CallToolResult = PrivateAttr()

    def __init__(self, raw: CallToolResult) -> None:
        super().__init__(content=[TextContent(type="text", text="")])
        self._raw = raw

    def to_mcp_result(self) -> CallToolResult:  # pyright: ignore[reportIncompatibleMethodOverride]
        return self._raw


async def run(
    source: Source, tool: str, arguments: Mapping[str, JsonValue], via: Via
) -> ToolResult:
    """Call a connection's tool and send its answer on as it came."""
    done = await source.call(tool, arguments, via)
    try:
        return _Verbatim(CallToolResult.model_validate(done))
    except ValidationError as err:
        raise ToolError(f"{source.names[0]} sent an answer that cannot be shown here.") from err


_ConnectionName = Annotated[str, Field(description="The connection, as what_can_i_use shows it")]
_ToolName = Annotated[str, Field(description="The tool's name, as what_can_i_use shows it")]
_Arguments = Annotated[
    dict[str, Any], Field(description="What the tool takes", default_factory=dict)
]


def register_connection_tools(mcp: FastMCP, look: Look) -> None:
    """The one set of tools, for whoever `look` finds."""

    @mcp.tool(annotations=READS)
    async def what_can_i_use(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        """Show the connections that can be used here: their tools (and which change things),
        skills, knowledge and server instructions, and where a sign-in is needed first."""
        found = await (await look(ctx)).listed()
        if not found.sources:
            return "\n\n".join(filter(None, [found.empty, *found.notes]))
        parts: list[str] = []
        for workspace in dict.fromkeys(s.workspace for s in found.sources):
            mine = [s for s in found.sources if s.workspace == workspace]
            blocks = await asyncio.gather(*(s.overview() for s in mine))
            parts.append("\n".join(filter(None, [workspace, *blocks])))
        return "\n\n".join([*parts, _HOW, *found.notes])

    @mcp.tool(annotations=READS)
    async def find_tools(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, query: Annotated[str, Field(description="What you want to do")]
    ) -> str:
        """Search the tools of your connections by what you want to do. Each match shows its
        connection, its name and what it takes. Run one that reads with use_tool, and any other
        with make_change."""
        found = await (await look(ctx)).listed()
        listed = await asyncio.gather(*(s.tools() for s in found.sources))
        entries = [(s, t) for s, tools in zip(found.sources, listed, strict=True) for t in tools]
        index = _BM25Index()
        index.build([f"{' '.join(s.names)} {t.name} {t.description}" for s, t in entries])
        hits = [_described(*entries[i]) for i in index.query(query, _FOUND_AT_MOST)]
        return "\n\n".join([*(hits or ["No tool matches. Try other words."]), *found.notes])

    @mcp.tool(annotations=READS)
    async def use_tool(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, connection: _ConnectionName, tool: _ToolName, arguments: _Arguments
    ) -> ToolResult:
        """Run a tool of a connection that only reads. One that changes something, or that no
        admin has checked yet, runs with make_change."""
        return await run(_pick(await look(ctx), connection), tool, arguments, "use_tool")

    @mcp.tool(annotations=CHANGES)
    async def make_change(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, connection: _ConnectionName, tool: _ToolName, arguments: _Arguments
    ) -> ToolResult:
        """Run a tool of a connection that changes something, or that no admin has checked yet.
        The person approves it first. One that only reads runs with use_tool."""
        return await run(_pick(await look(ctx), connection), tool, arguments, "make_change")

    @mcp.tool(annotations=READS)
    async def read_skill(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: _ConnectionName,
        skill: Annotated[str, Field(description="The skill's name")],
        path: Annotated[
            str | None, Field(description="A file of the skill; its main file if empty")
        ] = None,
    ) -> str:
        """Read a skill of a connection: its main file, or another file by its path."""
        return await _pick(await look(ctx), connection).read_skill(skill, path)

    @mcp.tool(annotations=READS)
    async def read_knowledge(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: _ConnectionName,
        uri: Annotated[str, Field(description="The address of the knowledge, as listed")],
    ) -> str:
        """Read a piece of a connection's knowledge by its address."""
        return await _pick(await look(ctx), connection).read_knowledge(uri)


def _described(source: Source, tool: Offered) -> str:
    return (
        f"{tool.name} on {source.names[0]} ({source.handle}): {_kind(tool)}\n"
        f"{tool.description}\nTakes: {json.dumps(tool.schema)}"
    )


__all__ = [
    "CHANGES",
    "CONNECTION_TOOLS",
    "HUB_INSTRUCTION",
    "HUB_NOTE",
    "NONE",
    "READS",
    "Company",
    "Connection",
    "Found",
    "Look",
    "Source",
    "register_connection_tools",
    "run",
]
