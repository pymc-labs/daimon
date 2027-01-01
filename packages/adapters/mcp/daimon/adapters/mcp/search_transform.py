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

Tools that can wait for the person's Approve (`APPROVAL_TOOLS`) stay listed by
name and refuse the ``call_tool`` proxy. Managed Agents applies a session's
per-tool ``always_ask`` to the name the model calls; through the proxy that
name is ``call_tool``, which daimon's toolset allows. A gated tool reached that
way would run with no card while its own entry still reads ``always_ask``, the
entry ``session_card_gap`` takes as proof of the card.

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

A routine's run lists `read_window` by name too, also for an agent with a chosen tool list
(`run_tools`): its session switches the tool on (`session_reads_windows`), and a name this
server left out would be dropped. A private job's run lists the tools its session enables
(`private_job.private_tools`), as a step does.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Sequence
from typing import TYPE_CHECKING, Annotated, Any, Protocol

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.own_tool_set import hidden_from
from daimon.core.capability_tools import WORKFLOW_STEP_TOOLS
from daimon.core.own_tools import ACTION_STEP_TOOLS, ROOM_WINDOW_TOOLS, list_reads_rooms
from daimon.core.private_job import private_run_names
from daimon.core.tool_safety import APPROVAL_TOOLS, proxy_refusal
from daimon.core.turn.unattended_capabilities import (
    StepTools,
    recorded_offers,
    step_daimon_names,
)
from daimon.core.workflows.tool_declarations import CLOSED_TOOLS
from fastmcp.exceptions import ToolError
from fastmcp.server.context import Context
from fastmcp.server.dependencies import get_context
from fastmcp.server.transforms.search import BM25SearchTransform
from fastmcp.tools.base import Tool, ToolResult

if TYPE_CHECKING:
    from fastmcp.server.transforms.search.base import SearchResultSerializer

__all__ = ["APPROVAL_TOOLS", "AgentChatAwareBM25SearchTransform", "RunningStep"]


_CLOSED_NAMES = frozenset(name.split("/", 1)[1] for name in CLOSED_TOOLS)


class PrivateRoutine(Protocol):
    """A verified routine's private fact, or None when its place is gone."""

    def __call__(self, auth: AuthIdentity) -> Awaitable[bool | None]: ...


class RunningStep(Protocol):
    """The tools of the agent step running in a credential's lane, or None when none runs
    (`agent_step.running_step_tools` with its database bound). A failed read raises."""

    def __call__(
        self, *, tenant_id: uuid.UUID, run_id: uuid.UUID, execution_id: uuid.UUID | None
    ) -> Awaitable[StepTools | None]: ...


def run_tools(auth: AuthIdentity) -> frozenset[str]:
    """What a run nobody watches is listed by name beside its agent's own tools: a workflow
    step its step tools, a routine's run the tools that read a whole period of a room
    (`own_tool_set`), unless its agent's list reads no room."""
    names = WORKFLOW_STEP_TOOLS if auth.workflow_run_id is not None else frozenset[str]()
    if auth.daimon_tools is not None and not list_reads_rooms(auth.daimon_tools):
        return names
    return names | {name for name in ROOM_WINDOW_TOOLS if not hidden_from(auth, name)}


def private_names_for(auth: AuthIdentity) -> frozenset[str]:
    """Daimon's tools listed to an ordinary private job's session. A contained run's are its
    grant's, decided live (`private_tool_names`)."""
    return private_run_names(
        recorded_offers(auth.daimon_tools),
        windows=frozenset(name for name in ROOM_WINDOW_TOOLS if not hidden_from(auth, name)),
    )


class ProxiedApprovalRefused(ToolError):
    """`call_tool` was asked for a tool that waits for approval (`proxy_refusal`)."""

    def __init__(self, text: str, *, tool: str, arguments: dict[str, Any]) -> None:
        super().__init__(text)
        self.tool, self.arguments = tool, arguments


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
        private_routine: PrivateRoutine | None = None,
    ) -> None:
        super().__init__(
            max_results=max_results,
            always_visible=sorted({*(always_visible or ()), *APPROVAL_TOOLS}),
            search_result_serializer=search_result_serializer,
        )
        self._running_step = running_step
        self._private_routine = private_routine

    async def _get_visible_tools(self, ctx: Context) -> Sequence[Tool]:
        """The catalog search ranks: the stock one, plus `APPROVAL_TOOLS`.

        The stock search leaves pinned tools out. A model that searches for a
        gated tool still finds it, and a proxied call gets the refusal that
        names it.
        """
        pinned = self._always_visible - APPROVAL_TOOLS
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
                raise ProxiedApprovalRefused(refusal, tool=name, arguments=arguments or {})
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
        if auth.action_step:
            return [tool for tool in tools if tool.name in ACTION_STEP_TOOLS]
        if auth.contained_claim is not None:
            # The visibility gate already narrowed this complete list to the run's grant.
            return tools
        if auth.content_free:
            # Exactly what it may call (`step_refusal`), whatever runs in its lane.
            return [tool for tool in tools if tool.name in _CLOSED_NAMES]
        if (private := await self._private_names(auth)) is not None:
            return await self._enabled_by_name(tools, private)
        if auth.isolated:
            # The visibility filter leaves the few it has (`isolated_tools`): nothing to search.
            return tools
        if (step := await self._step_names(auth)) is not None:
            return await self._enabled_by_name(tools, step)
        if auth.daimon_tools is not None:
            # A step's credential carries its agent's allowlist: its step tools stay.
            names = auth.daimon_tools
            return await self._enabled_by_name(tools, names | run_tools(auth))
        if auth.agent_id is not None or auth.is_operator:
            # Narrowed agent or operator session: skip the search collapse so
            # the visibility filter can surface the tools it was narrowed to.
            return tools
        listed = await super().transform_tools(tools)
        return [*listed, *(t for t in tools if t.name in run_tools(auth))]

    async def _private_names(self, auth: AuthIdentity) -> frozenset[str] | None:
        """The Daimon tools the session of a private job's run enables; None for any other."""
        if self._private_routine is None or auth.routine_id is None:
            return None
        private = await self._private_routine(auth)
        if private is None:
            return frozenset()
        if not private:
            return None
        return private_names_for(auth)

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
