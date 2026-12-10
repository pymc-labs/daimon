"""Which add-on families a call is offered: the family gate, beside the capability gate.

An add-on family's tools are offered only where all of these hold, read at every listing and
every call:

- the call is not a native turn's (`AuthIdentity.native_turn`). Such a turn checks the tools it
  is listed against the ones it was set up with, so a family turned on or off mid-run would
  stop it; it is offered none (`tests/parity/test_addon_deliberate_gaps.py`);
- Add-on tools is on where the call may run (`turned_off_here`);
- the family is on in the workspace: its applied file names it and the operator bound that
  line's connection to it (`families_on`).

Anywhere else a family's tools leave `tools/list` and the catalogue `search_tools` ranks, and
a call by name, direct or through `call_tool`, is refused as not offered (`not_offered`), which
reads as a name the server does not have: nothing shows that a family is installed. The gate
and the tool's own recheck, which reads the family's line again for its binding, decide in
one function (`offered_line`), so a family removed between the two is refused the same way.
Nothing is cached: the next listing or call shows a change.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.capability_gate import turned_off_here
from daimon.adapters.mcp.middleware.not_offered import not_offered
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.extend import Loaded
from daimon.core.features.tool_gate import ADDON_FEATURE
from daimon.core.ids import TenantId
from daimon.core.workspace_file import FamilyOn, families_on
from fastmcp import Context
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import Tool, ToolResult

import mcp.types as mt

__all__ = ["FamilyGateMiddleware", "offered_families", "offered_line"]


async def _offered_lines(
    runtime: McpRuntime,
    auth: AuthIdentity | None,
    keys: frozenset[str],
    origin_context_id: object,
) -> Mapping[str, FamilyOn]:
    """The workspace's lines of the families in ``keys`` this call is offered, by key. A call
    with no identity is offered none."""
    if auth is None or not keys or auth.native_turn:
        return {}
    if await turned_off_here(runtime, auth, ADDON_FEATURE, origin_context_id):
        return {}
    async with runtime.session_factory() as session:
        on = await families_on(session, TenantId(auth.tenant_id))
    return {key: line for key, line in on.items() if key in keys}


async def offered_families(
    runtime: McpRuntime, auth: AuthIdentity | None, catalogue: Loaded, origin_context_id: object
) -> frozenset[str]:
    """The keys of the families in ``catalogue`` this call is offered."""
    keys = frozenset(family.key for family in catalogue.families)
    return frozenset(await _offered_lines(runtime, auth, keys, origin_context_id))


async def offered_line(
    runtime: McpRuntime,
    auth: AuthIdentity | None,
    family: str,
    tool: str,
    origin_context_id: object,
) -> FamilyOn:
    """The workspace's line for ``family`` where a call of its ``tool`` is offered; anywhere
    else the call is refused as not offered (`not_offered`). The gate and the tool's own
    recheck both decide here."""
    line = (await _offered_lines(runtime, auth, frozenset({family}), origin_context_id)).get(family)
    if line is None:
        not_offered(tool)
    return line


async def _auth(ctx: Context | None) -> AuthIdentity | None:
    auth = await ctx.get_state("auth") if ctx is not None else None
    return auth if isinstance(auth, AuthIdentity) else None


class FamilyGateMiddleware(Middleware):
    """Offers an add-on family's tools only where the family is on (``offered_families``)."""

    def __init__(self, runtime: McpRuntime, catalogue: Loaded) -> None:
        self._runtime = runtime
        self._catalogue = catalogue

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        name = context.message.name
        family = self._catalogue.owners.get(name)
        if family is not None:
            origin = (context.message.arguments or {}).get("origin_context_id")
            auth = await _auth(context.fastmcp_context)
            await offered_line(self._runtime, auth, family, name, origin)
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
        auth = await _auth(context.fastmcp_context)
        offered = await offered_families(self._runtime, auth, self._catalogue, None)
        return [tool for tool in tools if tool.name not in owners or owners[tool.name] in offered]
