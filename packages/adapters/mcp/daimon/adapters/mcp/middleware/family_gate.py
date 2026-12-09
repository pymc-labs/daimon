"""Which add-on families a call is offered: the family gate, beside the capability gate.

An add-on family's tools are offered only where all of these hold, read at every listing and
every call:

- the call is not a native turn's (`AuthIdentity.native_turn`). Such a turn checks the tools it
  is listed against the ones it was set up with, so a family turned on or off mid-run would
  stop it; it is offered none (`tests/parity/test_addon_deliberate_gaps.py`);
- Demo chat is on where the call may run (`turned_off_here`);
- the family is on in the workspace: its applied file names it and the operator bound that
  line's connection to it (`families_on`).

Anywhere else a family's tools leave `tools/list` and the catalogue `search_tools` ranks, and
a call by name, direct or through `call_tool`, is refused as a name the server does not have.
Nothing is cached: the next listing or call shows a change.

`NotOfferedMiddleware`, outermost, answers every such call alike in plain words (`NOT_ON`):
a hidden add-on tool, a tool hidden from this caller and a name no tool has give the same
whole response, so a refusal never shows that a family is installed. It runs outside the
identity middleware, which audits each one as denied first. Daimon's own tools that a feature
turns off keep the capability gate's line, which names the feature: they are public.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Final

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.capability_gate import turned_off_here
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.addons import NOT_ON
from daimon.core.extend import Loaded
from daimon.core.features.tool_gate import ADDON_FEATURE
from daimon.core.ids import TenantId
from daimon.core.workspace_file import families_on
from fastmcp import Context
from fastmcp.exceptions import NotFoundError, ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import Tool, ToolResult

import mcp.types as mt

__all__ = ["FamilyGateMiddleware", "NotOfferedMiddleware", "offered_families"]

_NONE: Final = frozenset[str]()


async def offered_families(
    runtime: McpRuntime, auth: AuthIdentity, catalogue: Loaded, origin_context_id: object
) -> frozenset[str]:
    """The keys of the families in ``catalogue`` this call is offered."""
    if not catalogue.families or auth.native_turn:
        return _NONE
    if await turned_off_here(runtime, auth, ADDON_FEATURE, origin_context_id):
        return _NONE
    async with runtime.session_factory() as session:
        on = await families_on(session, TenantId(auth.tenant_id))
    return frozenset(on) & frozenset(family.key for family in catalogue.families)


class FamilyGateMiddleware(Middleware):
    """Offers an add-on family's tools only where the family is on (``offered_families``)."""

    def __init__(self, runtime: McpRuntime, catalogue: Loaded) -> None:
        self._runtime = runtime
        self._catalogue = catalogue

    async def _offered(self, ctx: Context | None, origin_context_id: object) -> frozenset[str]:
        auth = await ctx.get_state("auth") if ctx is not None else None
        if not isinstance(auth, AuthIdentity):
            return _NONE
        return await offered_families(self._runtime, auth, self._catalogue, origin_context_id)

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        name = context.message.name
        family = self._catalogue.owners.get(name)
        if family is not None:
            origin = (context.message.arguments or {}).get("origin_context_id")
            if family not in await self._offered(context.fastmcp_context, origin):
                # As the server answers a name it does not have.
                raise NotFoundError(f"Unknown tool: {name!r}")
        return await call_next(context)

    async def on_list_tools(
        self,
        context: MiddlewareContext[mt.ListToolsRequest],
        call_next: CallNext[mt.ListToolsRequest, Sequence[Tool]],
    ) -> Sequence[Tool]:
        tools = await call_next(context)
        owners = self._catalogue.owners
        if not any(tool.name in owners for tool in tools):
            return tools
        offered = await self._offered(context.fastmcp_context, None)
        return [tool for tool in tools if tool.name not in owners or owners[tool.name] in offered]


class NotOfferedMiddleware(Middleware):
    """Answers a call to a name this caller is not offered, for whatever reason, in plain
    words (``NOT_ON``), the same whole response for each. Added first, so it is outermost."""

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        try:
            return await call_next(context)
        except NotFoundError:
            raise ToolError(NOT_ON) from None
