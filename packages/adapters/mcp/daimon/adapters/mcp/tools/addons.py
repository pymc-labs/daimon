"""Add-on tools: each accepted family's read tools, registered after Daimon's own.

The server registers its own tools first, then the accepted catalogue (`accepted`, from the
names it registered), each tool as one `AddonTool`: read-only, with the argument schema of its
declaration. `FamilyGateMiddleware` offers a family's tools only where it is on, and
`CapabilityGateMiddleware` counts them as Add-on tools' (`ADDON_FEATURE`), a switch of
their own: the copied history's switch neither offers nor refuses them.

A call is one read receipt (`receipted`). Who asks and from where come from the call's verified
turn origin (`as_caller`), as for server history's read; every path but a person's Discord room
or DM reads nothing and leaves a `refused` receipt. Then the call is admitted (`admitted`): the
family is on here, and its binding is built from the workspace's file and the operator's
settings. It learns who asks at that tool and hands the rest to the live read
(`DemoPorts.live_read`), which decides after the outside call and commits the receipt before
anything is let out. The live read's release runs the same admission again before its own
last check: refused there, the call is refused as the gate refuses it; admitted otherwise
than at the call, what was fetched is dropped and the call builds again, as for any stale
read. Add-on tools' switch is checked for an add-on's tool there alone: the caller's build does
not check it again (`Built.gated`). A call's one deadline is 25 s from its receipt, the
outside call's 10 s included (`CALL_DEADLINE_S`); one whose last check has not passed by then
shares nothing and says the tool could not answer. Every answer is a line for the agent,
which tells the person in its own words.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Final

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.family_gate import offered_line
from daimon.adapters.mcp.middleware.not_offered import not_offered
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.search_transform import AgentChatAwareBM25SearchTransform
from daimon.adapters.mcp.tools._ctx import caller_auth
from daimon.adapters.mcp.tools.demo_refusals import (
    ADDON_APP,
    ADDON_LASTING,
    ADDON_NO_ROLES,
    ADDON_POLICY_UNREADABLE,
    ADDON_REFRESHING,
)
from daimon.adapters.mcp.tools.demo_workspace import Built, Caller, as_caller
from daimon.adapters.mcp.tools.receipted import receipted
from daimon.core.audience import AudienceContext
from daimon.core.extend import BaseModel, Binding, FamilyDecl, Item, Loaded, ReadTool
from daimon.core.features.addon_catalogue import accepted
from daimon.core.ids import TenantId
from daimon.core.stores.addon_bindings import BindingRefused, binding_settings, field_problems
from daimon.core.workspace_file import FamilyOn
from daimon.data.live_read import AddonFailed, LiveRead, add_on_code, asker_at
from daimon.data.store import CallReceipt
from fastmcp import FastMCP
from fastmcp.exceptions import FastMCPError, ToolError
from fastmcp.server.dependencies import get_context
from fastmcp.tools.base import Tool, ToolResult
from pydantic import Field, ValidationError
from sqlalchemy.ext.asyncio import AsyncConnection
from structlog.stdlib import BoundLogger, get_logger

from mcp.types import ToolAnnotations

__all__ = [
    "ADMISSION_INPUTS",
    "CHANGED",
    "FAILED",
    "NOTHING_HERE",
    "NOT_LINKED",
    "AddonTool",
    "register_addon_tools",
    "registered_names",
]

log: BoundLogger = get_logger(__name__)

NOT_LINKED: Final = "Your {title} account isn't connected yet. Ask an admin to connect it."
NOTHING_HERE: Final = "Nothing here is readable for everyone in this conversation."
CHANGED: Final = (
    "Who can read this changed while I was reading it, so nothing was shared. Ask again."
)
FAILED: Final = "The {title} tool couldn't answer just now. Nothing from it was shared."

#: Each input of an add-on call's admission (`admitted`), which its live read's release runs
#: again: a change of any of them committed during the fetch lets nothing out. A test changes
#: each one there (``test_a_change_of_any_admission_input_during_the_fetch_lets_nothing_out``).
ADMISSION_INPUTS: Final[tuple[str, ...]] = (
    "addon_tools",
    "file_families",
    "operator_binding",
    "binding_family",
)


class AddonTool(Tool):
    """One add-on read tool as the server lists and runs it."""

    answer: Callable[[Mapping[str, object]], Awaitable[str]] = Field(exclude=True)

    async def run(self, arguments: Mapping[str, object]) -> ToolResult:
        return self.convert_result(await self.answer(arguments))


def registered_names(mcp: FastMCP) -> frozenset[str]:
    """Every tool name the server answers to now: the tools registered on it and the names
    its tool search adds (`search_tools`, `call_tool`)."""
    # FastMCP lists its tools only asynchronously, and the server is built synchronously, so
    # the local provider's components are read where FastMCP keeps them.
    # `test_registered_names_are_what_the_server_answers_to` holds this to the async listing.
    components: Mapping[str, object] = vars(mcp.local_provider)["_components"]
    own = {tool.name for tool in components.values() if isinstance(tool, Tool)}
    searched = (
        name
        for transform in mcp.transforms
        if isinstance(transform, AgentChatAwareBM25SearchTransform)
        for name in transform.tool_names
    )
    return frozenset({*own, *searched})


def register_addon_tools(mcp: FastMCP, runtime: McpRuntime, found: Loaded | None = None) -> Loaded:
    """Register the accepted catalogue (``found``: what a test installs in place of the
    image's add-ons) after every other tool, and return it. With no data store there is
    nothing to read through, so nothing is registered."""
    if runtime.data_engine is None:
        return Loaded()
    catalogue = accepted(registered_names(mcp), found)
    for refusal in catalogue.refusals:
        log.warning("addon_refused", source=refusal.source, why=refusal.why)
    for family in catalogue.families:
        for tool in family.tools:
            mcp.add_tool(_tool(runtime, family, tool))
    return catalogue


def _tool(runtime: McpRuntime, family: FamilyDecl, tool: ReadTool) -> AddonTool:
    async def answer(arguments: Mapping[str, object]) -> str:
        auth = await caller_auth(get_context())
        return await read_addon(runtime, auth, family, tool, arguments)

    return AddonTool(
        name=tool.name,
        description=tool.summary,
        parameters=tool.args.model_json_schema(),
        annotations=ToolAnnotations(readOnlyHint=True),
        answer=answer,
    )


@dataclass(frozen=True, slots=True)
class _AddonCall:
    """One call of an add-on read tool: who calls which tool, with what."""

    runtime: McpRuntime
    auth: AuthIdentity
    family: FamilyDecl
    tool: ReadTool
    arguments: Mapping[str, object]


async def read_addon(
    runtime: McpRuntime,
    auth: AuthIdentity,
    family: FamilyDecl,
    tool: ReadTool,
    arguments: Mapping[str, object],
) -> str:
    """One call of an add-on read tool, with its one receipt: the items the person asking may
    read where they ask, or the line that says why there are none. Where the family is not
    offered to this call, as the family gate decides (`offered_line`), it is refused as not offered
    after a ``refused`` receipt, so it is answered as the gate's refusal is."""

    request = _AddonCall(runtime, auth, family, tool, arguments)

    async def body(call: CallReceipt) -> str:
        async def use(caller: Caller) -> str:
            return await _read(request, caller, call)

        built = Built(
            tool.name,
            refused=NOTHING_HERE,
            exhausted=CHANGED,
            late=FAILED.format(title=family.title),
            # Its own words for what refuses a build: shared add-on results, never history.
            app=ADDON_APP,
            unreadable=ADDON_POLICY_UNREADABLE,
            no_roles=ADDON_NO_ROLES,
            lasting=ADDON_LASTING,
            refreshing=ADDON_REFRESHING,
            gated=False,  # its admission checks Add-on tools' switch (`admitted`)
        )
        return await as_caller(runtime, auth, call, use, built)

    return await receipted(runtime, auth, tool.name, body, seconds=runtime.demo.call_deadline_s)


@dataclass(frozen=True, slots=True)
class Admitted:
    """What lets one add-on call read: the workspace's line for its family (where the file
    sends it, and the operator's binding of that connection: its family and settings), and
    the binding the product builds from them. Two admissions are the same when the line is."""

    line: FamilyOn
    binding: Binding = field(compare=False)


async def admitted(request: _AddonCall) -> Admitted:
    """The call's admission, the one check that lets an add-on call read, at the call and
    again at its live read's release: the family is offered here (`offered_line`: not a native
    turn, Add-on tools' switch as the gates decide it for the tool, the family on in the
    workspace), and the operator's settings for its connection are ones the family's model
    takes. Anywhere else the call is refused as not offered."""
    family, tool = request.family, request.tool
    origin = request.arguments.get("origin_context_id")
    line = await offered_line(request.runtime, request.auth, family.key, tool.name, origin)
    return Admitted(line, _binding(TenantId(request.auth.tenant_id), family, tool, line))


def _admitted_again(
    audience: AudienceContext, request: _AddonCall, admission: Admitted
) -> AudienceContext:
    """``audience``, whose rebuild at the live read's release admits the call again first:
    an admission refused there refuses the call, and one that is not ``admission`` builds
    nothing, which the release refuses as stale."""
    first = audience.rebuild

    async def rebuild(conn: AsyncConnection, released: AudienceContext) -> AudienceContext | None:
        if await admitted(request) != admission:
            return None
        return await first(conn, released)

    return replace(audience, rebuild=rebuild)


async def _read(request: _AddonCall, caller: Caller, call: CallReceipt) -> str:
    runtime, family, tool = request.runtime, request.family, request.tool
    try:
        admission = await admitted(request)
        binding = admission.binding
        args = _arguments(family, tool, request.arguments, call)
        asker = await asker_at(caller.engine, caller.audience, family, binding)
        if asker is None:
            log.warning("addon_unkeyable", family=family.key, tool=tool.name)
            raise AddonFailed
        audience = _admitted_again(caller.audience, request, admission)
        live = LiveRead(audience, family, tool.name, args, binding, asker, call)
        shown = await runtime.demo.live_read(caller.engine, live)
    except FastMCPError:  # a refusal: not offered here, or arguments the tool can't take
        call.outcome = "refused"
        raise
    except AddonFailed:
        call.outcome = "failed"
        return FAILED.format(title=family.title)
    title = family.title
    match shown.outcome:
        case "discarded":
            return CHANGED
        case "released" | "nothing":
            found = _serialised(shown.items) if shown.items else NOTHING_HERE
            return found if asker.subject else f"{found}\n\n{NOT_LINKED.format(title=title)}"


def _binding(tenant_id: TenantId, family: FamilyDecl, tool: ReadTool, line: FamilyOn) -> Binding:
    """The binding the product picks for the family in this workspace: the connection and
    namespace its file ``line`` names, and the operator's settings for that connection, read
    again with the family's model (none for a family that takes no settings). Settings the
    model refuses leave the family not offered."""
    refused = False
    settings: BaseModel | None = None
    with add_on_code(family, tool.name):
        try:
            settings = binding_settings(family, line.binding.settings)
        except BindingRefused as problem:
            log.warning("addon_binding_refused", family=family.key, problem=str(problem))
            refused = True
    if refused:
        not_offered(tool.name)
    where = line.where
    return Binding(tenant_id, where.connection, family.provider, where.namespace, settings)


def _arguments(
    family: FamilyDecl, tool: ReadTool, arguments: Mapping[str, object], call: CallReceipt
) -> BaseModel:
    """The call's arguments, read with the tool's model inside the add-on boundary. Arguments
    it refuses refuse the call, naming each field and never a value."""
    with add_on_code(family, tool.name):
        try:
            return tool.args.model_validate(dict(arguments))
        except ValidationError as error:
            problems = field_problems(error, tool.args, "arguments")
    call.outcome = "refused"
    raise ToolError(f"{tool.name} can't take these arguments: {problems}.")


def _serialised(items: Sequence[Item]) -> str:
    return "\n\n".join(f"{item.title}\n{item.text}".rstrip() for item in items)
