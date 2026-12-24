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

from daimon.core.capability_tools import CONNECTION_USE_TOOLS
from daimon.core.connections import calls
from daimon.core.connections.agent_use import UNKNOWN, Named, pick
from daimon.core.connections.calls import CallDeps, Caller, Result
from daimon.core.connections.decide import Via
from daimon.core.connections.model import Offered, Reach
from daimon.core.connections.model import Refused as NotPicked
from daimon.core.connections.review import INSTRUCTIONS
from daimon.core.connections.upstream import NeedsSignIn, Refused
from daimon.core.workflows.agent_step import LISTED_ONLY
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.transforms.search.bm25 import _BM25Index  # pyright: ignore[reportPrivateUsage]
from fastmcp.tools.base import ToolResult
from pydantic import Field, JsonValue, PrivateAttr, ValidationError

from mcp.types import CallToolResult, TextContent, ToolAnnotations

CONNECTION_TOOLS: Final = CONNECTION_USE_TOOLS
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
_FIND: Final = "find_tools searches them by what they do."
_HOW_APP: Final = "Run a tool that reads with use_tool, and any other with make_change."
_HOW_AGENT: Final = "Run a tool with use_tool, and one that says ask first with make_change."
_USE_APP: Final = (
    "Run a tool of a connection that only reads. One that changes things runs with make_change."
)
_USE_AGENT: Final = (
    "Run a tool of a connection. It reads, or changes things where an admin gave the tool full "
    "access. One that says ask first runs with make_change."
)
_CHANGE_APP: Final = (
    "Run a tool of a connection that changes things. One that only reads runs with use_tool."
)
_CHANGE_AGENT: Final = (
    "Run a tool of a connection that says ask first. The person approves this call on a card "
    "before it runs. Any other tool runs with use_tool."
)
_FOUND_AT_MOST: Final = 10


class Source(Named, Protocol):
    """One server in the list. `Connection` is the only kind."""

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


class Lacked(Protocol):
    """A connection a run would use with its owner's yes, which it does not have. A search that
    matches it asks the owner; the agent never sees it."""

    async def words(self) -> str:
        """What a search matches it by."""
        ...

    async def note(self) -> None:
        """Leave the note that the owner is to be asked."""
        ...


@dataclass(frozen=True, slots=True)
class Found:
    """What the caller may use here. `missing` answers a name that is not among `sources`, the
    same for one hidden here and one that does not exist; `empty` is said where there are none,
    `notes` end every list, whatever was found, and `lacking` is what a search may ask for."""

    sources: Sequence[Source]
    missing: str = UNKNOWN
    empty: str = NONE
    notes: tuple[str, ...] = ()
    lacking: Sequence[Lacked] = ()


Look = Callable[[Context], Awaitable[Found]]
"""Who is asking and where, as Daimon knows it and never from the tool's input. Raises
`ToolError` where nothing may be used at all."""


@dataclass(frozen=True, slots=True)
class Connection:
    """One connection `caller` reaches. `only` is all a workflow step's tool list leaves of it: no
    other tool, and no skill or knowledge."""

    deps: CallDeps
    caller: Caller
    reach: Reach
    handle: str
    workspace: str = ""
    only: frozenset[str] | None = None

    @property
    def names(self) -> tuple[str, ...]:
        return self.reach.names

    async def _listed(self) -> list[Offered] | NeedsSignIn | Refused:
        listed = await calls.list_tools(self.deps, self.caller, self.reach)
        if not isinstance(listed, list):
            return listed
        mine = (self._shown(t) for t in listed if self.only is None or t.name in self.only)
        return sorted(mine, key=lambda t: t.name)

    def _shown(self, tool: Offered) -> Offered:
        """The tool as its caller runs it."""
        return tool

    def _require(self, tool: str | None) -> None:
        if self.only is not None and tool not in self.only:
            raise ToolError(f"Refused: {LISTED_ONLY}")

    async def tools(self) -> list[Offered]:
        listed = await self._listed()
        return listed if isinstance(listed, list) else []

    async def call(self, tool: str, arguments: Mapping[str, JsonValue], via: Via) -> Result:
        self._require(tool)
        key = self.reach.handle
        return _ran(await calls.call(self.deps, self.caller, key, tool, arguments, via=via))

    async def read_skill(self, skill: str, path: str | None) -> str:
        self._require(None)
        key = self.reach.handle
        return _ran(await calls.read_skill(self.deps, self.caller, key, skill, path))

    async def read_knowledge(self, uri: str) -> str:
        self._require(None)
        key = self.reach.handle
        return _ran(await calls.read_knowledge(self.deps, self.caller, key, uri))

    async def overview(self) -> str:
        """What it holds. A part that could not be read never hides the others."""
        use, conn = (self.deps, self.caller, self.reach), self.reach.connection
        head = f"- {conn.name} ({self.handle})"
        if conn.paused:
            return f"{head}: paused, so nothing can be used for now."
        if self.only is None:
            tools, skills, knowledge = await asyncio.gather(
                self._listed(), calls.list_skills(*use), calls.list_knowledge(*use)
            )
        else:
            tools, skills, knowledge = await self._listed(), None, None
        lines: list[str] = []
        if isinstance(tools, list):
            if tools:
                shown = (f"{t.name} ({_kind(t)})" for t in tools)
                lines.append(f"  Tools: {', '.join(shown)}")
            if self.only is None and (said := await calls.instructions(*use)):
                lines.append(f"  {INSTRUCTIONS}: {said}")
        if isinstance(skills, list) and skills:
            shown = (_skill_line(s.name, s.frontmatter) for s in skills)
            lines.append(f"  Skills: {', '.join(shown)}")
        if isinstance(knowledge, list) and knowledge:
            shown = (f"{name} ({uri})" for name, uri in knowledge)
            lines.append(f"  Knowledge: {', '.join(shown)}")
        parts = (tools, skills, knowledge)
        if any(isinstance(part, NeedsSignIn) for part in parts):
            head += f": {await calls.how_to_sign_in(self.deps, self.caller, self.reach)}"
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
    does = "reads" if tool.reads else "changes things"
    return f"{does}, ask first" if tool.level == "ask" else does


def _skill_line(name: str, frontmatter: Mapping[str, JsonValue]) -> str:
    description = frontmatter.get("description")
    return f"{name} ({description})" if isinstance(description, str) and description else name


def _pick(found: Found, wanted: str) -> Source:
    picked = pick(found.sources, wanted, missing=found.missing)
    if isinstance(picked, NotPicked):
        raise ToolError(picked.text)
    return picked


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


async def overview(found: Found, *, app: bool) -> str:
    """Everything the caller may use here, for them to choose from. `app` is a coding tool."""
    if not found.sources:
        return "\n\n".join(filter(None, [found.empty, *found.notes]))
    parts: list[str] = []
    for workspace in dict.fromkeys(s.workspace for s in found.sources):
        mine = [s for s in found.sources if s.workspace == workspace]
        blocks = await asyncio.gather(*(s.overview() for s in mine))
        parts.append("\n".join(filter(None, [workspace, *blocks])))
    return "\n\n".join([*parts, f"{_HOW_APP if app else _HOW_AGENT} {_FIND}", *found.notes])


def register_connection_tools(
    mcp: FastMCP, look: Look, *, app: bool, tags: set[str] | None = None
) -> None:
    """The one set of tools, for whoever `look` finds. `tags` name the chat apps that have
    them, where that matters. A coding tool (`app`) asks its person by how a tool is marked, so
    its `use_tool` is marked as a read and never runs a change; an agent's runs whatever has
    full access, so it is not."""

    @mcp.tool(annotations=READS, tags=tags)
    async def what_can_i_use(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        """Show the connections that can be used here: their tools (which change things, and
        which ask first), skills, knowledge and server instructions, and where a sign-in is
        needed first."""
        return await overview(await look(ctx), app=app)

    @mcp.tool(annotations=READS, tags=tags)
    async def find_tools(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, query: Annotated[str, Field(description="What you want to do")]
    ) -> str:
        """Search the tools of your connections by what you want to do. Each match shows its
        connection, its name, whether it changes things or asks first, and what it takes."""
        found = await look(ctx)
        listed = await asyncio.gather(*(s.tools() for s in found.sources))
        entries = [(s, t) for s, tools in zip(found.sources, listed, strict=True) for t in tools]
        index = _BM25Index()
        index.build([f"{' '.join(s.names)} {t.name} {t.description}" for s, t in entries])
        hits = [_described(*entries[i]) for i in index.query(query, _FOUND_AT_MOST)]
        await _ask_for_matches(found.lacking, query)
        return "\n\n".join([*(hits or ["No tool matches. Try other words."]), *found.notes])

    @mcp.tool(
        annotations=READS if app else None,
        description=_USE_APP if app else _USE_AGENT,
        tags=tags,
    )
    async def use_tool(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, connection: _ConnectionName, tool: _ToolName, arguments: _Arguments
    ) -> ToolResult:
        return await run(_pick(await look(ctx), connection), tool, arguments, "use_tool")

    @mcp.tool(annotations=CHANGES, description=_CHANGE_APP if app else _CHANGE_AGENT, tags=tags)
    async def make_change(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, connection: _ConnectionName, tool: _ToolName, arguments: _Arguments
    ) -> ToolResult:
        return await run(_pick(await look(ctx), connection), tool, arguments, "make_change")

    @mcp.tool(annotations=READS, tags=tags)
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

    @mcp.tool(annotations=READS, tags=tags)
    async def read_knowledge(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: _ConnectionName,
        uri: Annotated[str, Field(description="The address of the knowledge, as listed")],
    ) -> str:
        """Read a piece of a connection's knowledge by its address."""
        return await _pick(await look(ctx), connection).read_knowledge(uri)


async def _ask_for_matches(lacking: Sequence[Lacked], query: str) -> None:
    """The search's own matching, over what a run lacks: each match leaves its note."""
    if not lacking:
        return
    index = _BM25Index()
    index.build(list(await asyncio.gather(*(item.words() for item in lacking))))
    for i in index.query(query, _FOUND_AT_MOST):
        await lacking[i].note()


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
    "Connection",
    "Found",
    "Lacked",
    "Look",
    "Source",
    "overview",
    "register_connection_tools",
    "run",
]
