"""Agent-chat-aware BM25 search transform.

The stock ``BM25SearchTransform`` collapses ``tools/list`` to
``[*pinned, search_tools, call_tool]`` so a large catalog is discovered via
search instead of listed in full. That's right for the admin/user surface, but
wrong for a per-agent token: the IdentityMiddleware narrows such a session to
agent-chat tools via ``disable_components(match_all=True)`` +
``enable_components(tags={"agent-chat"})``, and the synthetic search/call tools
carry no ``agent-chat`` tag, so the ``match_all`` disable hides them — leaving
``tools/list`` empty even though ``tools/call`` still works.

For a narrowed agent session the catalog is small — the six ``agent_chat``
tools plus the eight tools tagged ``agent-chat`` in ``self_edit``/``vault``
— so search is pointless. This subclass detects the narrowing (the
request's ``auth`` state has a non-null ``agent_id``) and returns the
catalog unchanged, letting the visibility filter narrow it to exactly the
agent-chat-tagged tools. An operator token is narrowed the same way, to the
tools tagged with its scopes, and lists them directly too.

A chat agent whose daimon toolset enables tools one by one (its identity's
``daimon_tools``) lists exactly those tools. Managed Agents only exposes the
names a toolset enables, so a tool reached only through ``call_tool`` would be
dropped from such an agent unless the list named the proxy too.

A chat on a platform is also shown the tools `listed_by_name` names there (Server history's
search on Discord), and search still finds them. A native turn is not: its list was captured
when it was set up (`AuthIdentity.native_turn`).

Tools that can wait for the person's Approve (`APPROVAL_TOOLS`) stay listed by
name and refuse the ``call_tool`` proxy. Managed Agents applies a session's
per-tool ``always_ask`` to the name the model calls; through the proxy that
name is ``call_tool``, which daimon's toolset allows. A gated tool reached that
way would run with no card while its own entry still reads ``always_ask``, the
entry ``session_card_gap`` takes as proof of the card. Every tool with a part the owner's
rule may decide (`OWNER_RULE_TOOLS`) is listed by name too: the server asks for it on its
stored card by its own name, and refuses it through ``call_tool``.

A workflow step's credential on Managed Agents lists the Daimon tools its session enables
(`step_daimon_names`): the tools its `tools:` list names that its agent offers, and the
proxies and step tools only where the step keeps them. The agent's offer is what this server
recorded (`recorded_offers`): a default-on toolset counts as offering every tool, so a tool it
switched off alone is still listed. A proxy its session refuses would cost the step a call,
and a named tool behind the proxies alone would leave it with no tool to use. A failed lookup
of the running step fails the listing. With no step running, or a step that keeps its
agent's toolset, it lists as below, with the
step tools (`WORKFLOW_STEP_TOOLS`) by name: its brief says "call complete_step", and a model
that sees only the proxies can conclude the step tools are missing and end the step with no
result. A provider turn's step keeps that listing too (`AuthIdentity.server_decides_step`):
its turn checks the list against the catalogue it captured (`template_mcp`), and this server
decides its calls.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Sequence
from typing import TYPE_CHECKING, Annotated, Any, Protocol

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.own_tool_set import hidden_from
from daimon.core.capability_tools import WORKFLOW_STEP_TOOLS, listed_by_name
from daimon.core.described.asks import OWNER_RULE_TOOLS
from daimon.core.tool_safety import APPROVAL_TOOLS, proxy_refusal
from daimon.core.turn.unattended_capabilities import (
    StepTools,
    recorded_offers,
    step_daimon_names,
)
from fastmcp.exceptions import ToolError
from fastmcp.server.context import Context
from fastmcp.server.dependencies import get_context
from fastmcp.server.transforms.search import BM25SearchTransform
from fastmcp.tools.base import Tool, ToolResult

if TYPE_CHECKING:
    from fastmcp.server.transforms.search.base import SearchResultSerializer

__all__ = ["APPROVAL_TOOLS", "AgentChatAwareBM25SearchTransform", "RunningStep"]


_BY_NAME: frozenset[str] = APPROVAL_TOOLS | OWNER_RULE_TOOLS
"""Listed by their own name beside search, and found by it too."""


class RunningStep(Protocol):
    """The tools of the agent step running in a credential's lane, or None when none runs
    (`agent_step.running_step_tools` with its database bound). A failed read raises."""

    def __call__(
        self, *, tenant_id: uuid.UUID, run_id: uuid.UUID, execution_id: uuid.UUID | None
    ) -> Awaitable[StepTools | None]: ...


class AgentChatAwareBM25SearchTransform(BM25SearchTransform):
    """BM25 search collapse that yields to per-agent narrowing.

    Narrowed agent and operator sessions list their tools directly; every
    other session gets the normal search interface, with `APPROVAL_TOOLS`
    pinned beside it and refused through ``call_tool``.
    """

    def __init__(
        self,
        *,
        max_results: int = 5,
        always_visible: list[str] | None = None,
        search_result_serializer: SearchResultSerializer | None = None,
        running_step: RunningStep | None = None,
    ) -> None:
        super().__init__(
            max_results=max_results,
            always_visible=sorted({*(always_visible or ()), *_BY_NAME}),
            search_result_serializer=search_result_serializer,
        )
        self._running_step = running_step

    @property
    def tool_names(self) -> frozenset[str]:
        """The names of the two tools the search adds: search, and the call by name."""
        return frozenset({self._search_tool_name, self._call_tool_name})

    async def _get_visible_tools(self, ctx: Context) -> Sequence[Tool]:
        """The catalog search ranks: the stock one, plus the tools listed by name.

        The stock search leaves pinned tools out. A model that searches for a
        gated tool still finds it, and a proxied call gets the refusal that
        names it.
        """
        pinned = self._always_visible - _BY_NAME
        return [t for t in await self.get_tool_catalog(ctx) if t.name not in pinned]

    def _make_call_tool(self) -> Tool:
        """The stock proxy, refusing `APPROVAL_TOOLS`."""
        synthetic = {self._call_tool_name, self._search_tool_name}

        async def call_tool(
            name: Annotated[str, "The name of the tool to call"],
            arguments: Annotated[dict[str, Any] | None, "Arguments to pass to the tool"] = None,
            ctx: Context = None,  # pyright: ignore[reportArgumentType]
        ) -> ToolResult:
            """Call a tool by name with the given arguments.

            Use this to execute tools discovered via search_tools.
            """
            # A tool of the caller's other set is unknown to it, so it gets no approval
            # refusal that would name it: the call below fails as for a made-up name.
            auth = await ctx.get_state("auth")
            hidden = isinstance(auth, AuthIdentity) and hidden_from(auth, name)
            if not hidden and (refusal := proxy_refusal(name)) is not None:
                raise ToolError(refusal)
            if name in synthetic:
                raise ValueError(
                    f"'{name}' is a synthetic search tool and cannot be called via the "
                    "call_tool proxy"
                )
            return await ctx.fastmcp.call_tool(name, arguments)

        return Tool.from_function(fn=call_tool, name=self._call_tool_name)

    async def transform_tools(self, tools: Sequence[Tool]) -> Sequence[Tool]:
        try:
            ctx = get_context()
        except RuntimeError:
            # No active request context (no narrowing info) — use search.
            return await super().transform_tools(tools)
        auth = await ctx.get_state("auth")
        if not isinstance(auth, AuthIdentity):
            return await super().transform_tools(tools)
        if (step := await self._step_names(auth)) is not None:
            return await self._enabled_by_name(tools, step)
        if auth.daimon_tools is not None:
            # A step's credential carries its agent's allowlist: its step tools stay.
            names = auth.daimon_tools
            if auth.workflow_run_id is not None:
                names = names | WORKFLOW_STEP_TOOLS
            return await self._enabled_by_name(tools, names)
        if auth.agent_id is not None or auth.is_operator:
            # Narrowed agent or operator session: skip the search collapse so
            # the visibility filter can surface the tools it was narrowed to.
            return tools
        listed = await super().transform_tools(tools)
        if not auth.native_turn:
            # Shown by name on its platform (`listed_by_name`); a place's Off takes it off
            # again: the capability gate for this list, the session's toolset for a chat's.
            named = listed_by_name(auth.platform) - {tool.name for tool in listed}
            listed = [*listed, *(tool for tool in tools if tool.name in named)]
        if auth.workflow_run_id is not None:
            listed = [*listed, *(t for t in tools if t.name in WORKFLOW_STEP_TOOLS)]
        return listed

    async def _step_names(self, auth: AuthIdentity) -> frozenset[str] | None:
        """The Daimon tools the session of the step running in `auth`'s lane enables
        (`step_daimon_names`), with its agent's toolset as this server knows it
        (`recorded_offers`). None for a credential no step signed, a step this server decides
        (a provider turn's), no step running, or a step that keeps its agent's toolset."""
        if self._running_step is None or auth.workflow_run_id is None or auth.server_decides_step:
            return None
        step = await self._running_step(
            tenant_id=auth.tenant_id, run_id=auth.workflow_run_id, execution_id=auth.execution_id
        )
        if step is None:
            return None
        return step_daimon_names(step, recorded_offers(auth.daimon_tools))

    async def _enabled_by_name(self, tools: Sequence[Tool], names: frozenset[str]) -> list[Tool]:
        """`names` listed directly, with the search proxies only when `names` holds them."""
        listed = [tool for tool in tools if tool.name in names]
        proxies = names & {self._search_tool_name, self._call_tool_name}
        if proxies:
            listed.extend(
                tool for tool in await super().transform_tools(tools) if tool.name in proxies
            )
        return listed
