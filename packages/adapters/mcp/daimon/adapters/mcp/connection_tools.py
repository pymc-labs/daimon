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
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Annotated, Any, Final

from daimon.core.capability_tools import CONNECTION_USE_TOOLS
from daimon.core.connections import calls, sign_in, skills_knowledge
from daimon.core.connections.agent_use import UNKNOWN, pick, resembles
from daimon.core.connections.calls import CallDeps, Caller, Result
from daimon.core.connections.decide import Via
from daimon.core.connections.model import Offered, Reach, Refused, shown_host
from daimon.core.connections.review import INSTRUCTIONS
from daimon.core.connections.upstream import NeedsSignIn
from daimon.core.workflows.agent_step import LISTED_ONLY
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.transforms.search.bm25 import _BM25Index  # pyright: ignore[reportPrivateUsage]
from fastmcp.tools.base import ToolResult
from pydantic import Field, JsonValue, PrivateAttr, ValidationError

from mcp.types import CallToolResult, TextContent, ToolAnnotations

CONNECTION_TOOLS: Final = CONNECTION_USE_TOOLS
READS: Final = ToolAnnotations(read_only_hint=True)
CHANGES: Final = ToolAnnotations(read_only_hint=False, destructive_hint=True)

HUB_INSTRUCTION: Final = (
    "If you have connections, what_can_i_use shows them; a connection's tool you do not see "
    "listed runs with use_tool, or with make_change if it changes something."
)
#: The line a coding tool's list ends with.
HUB_NOTE: Final = "Daimons you can talk to are listed by list_daimons."
NONE: Final = "No connections are available to you. Add one, or ask an admin to share one."
#: The same for someone who can add none.
NONE_TO_ADD: Final = "No connections are available to you. Ask an admin to share one."
_FIND: Final = "find_tools searches them by what they do."
_HOW_APP: Final = "Run a tool that reads with use_tool, and any other with make_change."
_HOW_AGENT: Final = "Run a tool with use_tool, and one that says ask first with make_change."
_USE_APP: Final = (
    "Run a tool of a connection that only reads. One that changes things runs with make_change."
)
_USE_AGENT: Final = (
    "Run a tool of a connection. It reads, or makes changes that an admin lets it make without "
    "asking. One that says ask first runs with make_change."
)
_CHANGE_APP: Final = (
    "Run a tool of a connection that changes things. One that only reads runs with use_tool."
)
_CHANGE_AGENT: Final = (
    "Run a tool of a connection that says ask first. The person approves this call on a card "
    "before it runs. Any other tool runs with use_tool."
)
_FOUND_AT_MOST: Final = 10
HAVE: Final = "You have here:"
_NO_TOOL: Final = "No tool matches. Try other words."


@dataclass(frozen=True, slots=True)
class Found:
    """What the caller may use here. `sources` is what a list shows. A call finds the one it
    names with `by_name`, else among `sources`, and `missing` answers a name that is not there,
    the same for one hidden here and one that does not exist. `empty` is said where there are
    none, and `notes` end every list, whatever was found."""

    sources: Sequence[Connection]
    missing: str = UNKNOWN
    empty: str = NONE
    notes: tuple[str, ...] = ()
    by_name: Callable[[str], Awaitable[Connection | Refused]] | None = None
    describe_listed: bool = False

    async def find(self, wanted: str) -> Connection:
        if self.by_name is not None:
            return _ran(await self.by_name(wanted))
        return _ran(pick(self.sources, wanted, missing=self.missing))


Look = Callable[[Context], Awaitable[Found]]
"""Who is asking and where, as Daimon knows it and never from the tool's input. Raises
`ToolError` where nothing may be used at all."""


@dataclass(frozen=True, slots=True)
class Connection:
    """One connection `caller` reaches. `only` is all a workflow step's tool list, or a
    private job's, leaves of it: no other tool, and no skill or knowledge. `refusal` is what a
    call to any other is told. `mark` is said in a list of a connection that not everyone in the
    room has. `contained` is one whose `only` a contained run's grant cut: nothing outside it is
    named."""

    deps: CallDeps
    caller: Caller
    reach: Reach
    handle: str
    workspace: str = ""
    only: frozenset[str] | None = None
    refusal: str = f"Refused: {LISTED_ONLY}"
    mark: str = ""
    contained: bool = False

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
            raise ToolError(self.refusal)

    async def tools(self) -> list[Offered]:
        listed = await self._listed()
        return listed if isinstance(listed, list) else []

    async def call(self, tool: str, arguments: Mapping[str, JsonValue], via: Via) -> Result:
        self._require(tool)
        return await self._call_at(self.reach.handle, tool, arguments, via)

    async def _call_at(
        self, destination: str | Reach, tool: str, arguments: Mapping[str, JsonValue], via: Via
    ) -> Result:
        return _ran(await calls.call(self.deps, self.caller, destination, tool, arguments, via=via))

    async def read_skill(self, skill: str, path: str | None) -> str:
        self._require(None)
        key = self.reach.handle
        return _ran(await skills_knowledge.read_skill(self.deps, self.caller, key, skill, path))

    async def read_knowledge(self, uri: str) -> str:
        self._require(None)
        key = self.reach.handle
        return _ran(await skills_knowledge.read_knowledge(self.deps, self.caller, key, uri))

    async def overview(self, *, describe: bool = False, whole: bool = True) -> str:
        """What it holds. A part that could not be read never hides the others. One that is
        `mark`ed is only named unless `whole`: nothing is asked of its server, and no skill,
        knowledge or instruction of it is read out to a room."""
        use, conn = (self.deps, self.caller, self.reach), self.reach.connection
        head = f"- {conn.name} ({self.handle}){f', {self.mark}' if self.mark else ''}"
        if self.mark and not whole:
            return f"{head}: what_can_i_use with connection {self.handle} shows its tools."
        if conn.paused:
            return f"{head}: paused, so nothing can be used for now."
        if self.only is None:
            tools, skills, knowledge = await asyncio.gather(
                self._listed(),
                skills_knowledge.list_skills(*use),
                skills_knowledge.list_knowledge(*use),
            )
        else:
            tools, skills, knowledge = await self._listed(), None, None
        lines: list[str] = []
        if isinstance(tools, list):
            if tools:
                if describe:
                    lines.extend(f"  {_described(self, t)}" for t in tools)
                else:
                    shown = (f"{t.name} ({_kind(t)})" for t in tools)
                    lines.append(f"  Tools: {', '.join(shown)}")
            told = not describe and not self.contained
            if told and (chat_only := await calls.only_in_chat(*use)):
                lines.append(f"  Only in a Daimon chat: {', '.join(chat_only)}")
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
            head += f": {await sign_in.how_to_sign_in(self.deps, self.caller, self.reach)}"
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


class _Verbatim(ToolResult):
    """A connection's own answer, sent on exactly as it came."""

    _raw: CallToolResult = PrivateAttr()

    def __init__(self, raw: CallToolResult) -> None:
        super().__init__(content=[TextContent(type="text", text="")], is_error=raw.is_error)
        self._raw = raw

    def to_mcp_result(self) -> CallToolResult:  # pyright: ignore[reportIncompatibleMethodOverride]
        return self._raw


async def run(
    source: Connection, tool: str, arguments: Mapping[str, JsonValue], via: Via
) -> ToolResult:
    """Call a connection's tool and send its answer on as it came."""
    done = await source.call(tool, arguments, via)
    try:
        return _Verbatim(CallToolResult.model_validate(done))
    except ValidationError as err:
        raise ToolError(f"{source.names[0]} sent an answer that cannot be shown here.") from err


_ConnectionName = Annotated[str, Field(description="The connection, as what_can_i_use shows it")]
_Only = Annotated[
    str | None,
    Field(
        description="Part of a name or address as the person said it, even misspelled; else all",
        max_length=200,
    ),
]
_ToolName = Annotated[str, Field(description="The tool's name, as what_can_i_use shows it")]
_Arguments = Annotated[
    dict[str, Any], Field(description="What the tool takes", default_factory=dict)
]


async def overview(found: Found, *, app: bool, whole: Collection[str] = ()) -> str:
    """Everything the caller may use here, for them to choose from. `app` is a coding tool. A
    marked connection is one line, unless its handle is in `whole`."""
    if not found.sources:
        return "\n\n".join(filter(None, [found.empty, *found.notes]))
    parts: list[str] = []
    for workspace in dict.fromkeys(s.workspace for s in found.sources):
        mine = [s for s in found.sources if s.workspace == workspace]
        blocks = await asyncio.gather(
            *(s.overview(describe=found.describe_listed, whole=s.handle in whole) for s in mine)
        )
        parts.append("\n".join(filter(None, [workspace, *blocks])))
    how = (
        "Run a listed connection tool with use_tool."
        if found.describe_listed
        else f"{_HOW_APP if app else _HOW_AGENT} {_FIND}"
    )
    return "\n\n".join([*parts, how, *found.notes])


def _narrow(found: Found, connection: str | None) -> Found:
    """`found` kept to the connections a person's words may mean: part of a name or of the
    server's address, in any case, with a small slip. None match: it says so and names those
    they have here. Only a look takes it so; a call needs the exact name (`Found.find`)."""
    if not connection or not found.sources:
        return found
    said = [
        s
        for s in found.sources
        if resembles(connection, (*s.names, s.handle, shown_host(s.reach.connection)))
    ]
    if said:
        return replace(found, sources=said)
    names = ", ".join(f"{s.names[0]} ({s.handle})" for s in found.sources)
    return replace(found, sources=[], empty=f"No connection here matches that. {HAVE} {names}.")


def register_connection_tools(mcp: FastMCP, look: Look, *, app: bool) -> None:
    """The one set of tools, for whoever `look` finds. A coding tool (`app`) asks its person by
    how a tool is marked, so its `use_tool` is marked as a read and never runs a change; an
    agent's runs whatever has full access, so it is not."""

    @mcp.tool(annotations=READS)
    async def what_can_i_use(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, connection: _Only = None
    ) -> str:
        """Show the connections that can be used here: their tools (which change things, and
        which ask first), skills, knowledge and server instructions, and what is needed first
        where something is: a sign-in, or the person's yes. `connection` shows only the matching
        ones."""
        found = _narrow(await look(ctx), connection)
        return await overview(found, app=app, whole={s.handle for s in found.sources if connection})

    @mcp.tool(annotations=READS)
    async def find_tools(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        query: Annotated[str, Field(description="What you want to do")],
        connection: _Only = None,
    ) -> str:
        """Search the tools of your connections by what you want to do. Each match shows its
        connection, its name, whether it changes things or asks first, and what it takes.
        `connection` searches only the matching ones."""
        found = _narrow(await look(ctx), connection)
        if connection and not found.sources:
            return "\n\n".join(filter(None, [found.empty, *found.notes])) or _NO_TOOL
        listed = await asyncio.gather(*(s.tools() for s in found.sources))
        entries = [(s, t) for s, tools in zip(found.sources, listed, strict=True) for t in tools]
        index = _BM25Index()
        index.build([f"{' '.join(s.names)} {t.name} {t.description}" for s, t in entries])
        hits = [_described(*entries[i]) for i in index.query(query, _FOUND_AT_MOST)]
        return "\n\n".join([*(hits or [_NO_TOOL]), *found.notes])

    @mcp.tool(
        annotations=READS if app else None,
        description=_USE_APP if app else _USE_AGENT,
    )
    async def use_tool(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, connection: _ConnectionName, tool: _ToolName, arguments: _Arguments
    ) -> ToolResult:
        return await run(await (await look(ctx)).find(connection), tool, arguments, "use_tool")

    @mcp.tool(annotations=CHANGES, description=_CHANGE_APP if app else _CHANGE_AGENT)
    async def make_change(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, connection: _ConnectionName, tool: _ToolName, arguments: _Arguments
    ) -> ToolResult:
        return await run(await (await look(ctx)).find(connection), tool, arguments, "make_change")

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
        return await (await (await look(ctx)).find(connection)).read_skill(skill, path)

    @mcp.tool(annotations=READS)
    async def read_knowledge(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: _ConnectionName,
        uri: Annotated[str, Field(description="The address of the knowledge, as listed")],
    ) -> str:
        """Read a piece of a connection's knowledge by its address."""
        return await (await (await look(ctx)).find(connection)).read_knowledge(uri)


def _described(source: Connection, tool: Offered) -> str:
    mark = f", {source.mark}" if source.mark else ""
    return (
        f"{tool.name} on {source.names[0]} ({source.handle}): {_kind(tool)}{mark}\n"
        f"{tool.description}\nTakes: {json.dumps(tool.schema)}"
    )


__all__ = [
    "CHANGES",
    "CONNECTION_TOOLS",
    "HAVE",
    "HUB_INSTRUCTION",
    "HUB_NOTE",
    "NONE",
    "NONE_TO_ADD",
    "READS",
    "Connection",
    "Found",
    "Look",
    "overview",
    "register_connection_tools",
    "run",
]
