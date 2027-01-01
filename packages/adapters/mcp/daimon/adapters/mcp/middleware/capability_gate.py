"""The server's own check that a capability feature Off refuses its tools, on every path.

Claude sessions are not offered these tools (`SessionToolset`), but Gemini and OpenAI turns,
external MCP clients and agent keys reach the server directly, so the server refuses the call.
`call_tool` re-enters the middleware with the inner tool's name, so proxied calls are covered.

tools/list is filtered for every caller except a chat-execution credential: the native turn
checks this catalogue against its consent, less the tools Off at its place, which a template's
allowlist leaves out (`turn/template_mcp.py`); Claude sessions hide them in their session
config. Such a caller is refused at call time, and `search_tools` leaves them out of its
results, so a feature that is Off here is not found (`_SEARCHING`).

A tool whose setup this server lacks (`SERVER_SETUP`) leaves every list, that credential's too,
and its call is refused as not set up: a worker can't judge that setup, and the server's
settings, so that catalogue, stay fixed while it runs. So does a tool whose feature does not
exist in the caller's workspace (`in_workspace`). Where pages are absent or not set up, or off
for any other caller, the watch tools are listed without their page source and words
(`without_pages`), and off Discord not at all.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Final

import structlog
from daimon.adapters.mcp.auth.resolver import AuthIdentity, token_channel_id
from daimon.adapters.mcp.contained_access import ContainedDecision, admitted_identity
from daimon.adapters.mcp.middleware.listing_mark import mark_undecided
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.search_transform import ProxiedApprovalRefused
from daimon.adapters.mcp.tools._channel_policy import get_verified_origin, list_running_origins
from daimon.adapters.mcp.tools._pageless import WATCH_TOOLS, without_pages
from daimon.adapters.mcp.tools.skill_loading import session_skills
from daimon.core.after_company_data import after_company_data_refusal, connection_used
from daimon.core.config import Settings
from daimon.core.connections.declared import declared_policy
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.door_registration import personal_registrations
from daimon.core.features.deployment import in_workspace
from daimon.core.features.registry import DYNAMIC, DYNAMIC_KEYS, FEATURES
from daimon.core.features.snapshot import (
    FeaturePlace,
    feature_in,
    resolve_features,
    server_setup_met,
)
from daimon.core.features.surface import ask_to_turn_on
from daimon.core.features.tool_gate import (
    GATED_KEYS,
    MERGED_TOOL_FEATURES,
    gated_tools,
    hides_tools,
    second_gate,
    server_gate_key,
)
from daimon.core.ma_resolver import find_agent_by_derived_uuid_cached
from daimon.core.own_tools import ACTION_STEP_TOOLS, candidate_old_names
from daimon.core.personal_tools import COMPANY_DATA_TOOLS
from daimon.core.private_job import ONLY_TO_OWNER, PRIVATE_DAIMON_TOOLS
from daimon.core.routine_place import RUN_UNAVAILABLE
from daimon.core.rule_views import routine_feature_place
from daimon.core.security_audit import record_denial
from daimon.core.skill_loading import SKILL_LOADER_TOOLS
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.routines import get_routine
from daimon.core.stores.session_settle_state import (
    AgentChatSession,
    find_agent_chat_session,
    has_read_company_data,
)
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import (
    CONNECTION_CARD_TOOLS,
    DAIMON_SERVER_NAME,
    RENAMED_DAIMON_TOOLS,
    ToolCall,
    unwrap_daimon_call,
)
from daimon.core.turn.posture import PolicyApproval, ToolConfirmationResult
from daimon.core.workflows.agent_step import running_step_decider
from daimon.core.workflows.place import bound_step
from daimon.core.workflows.runs import running_action_tool
from daimon.core.workflows.step_calls import NOT_RUN
from daimon.core.workflows.tool_declarations import CLOSED_TOOLS
from fastmcp.exceptions import NotFoundError, ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import Tool, ToolResult
from sqlalchemy.exc import SQLAlchemyError

import mcp.types as mt

log = structlog.get_logger(__name__)

#: Audit reason for a call refused because its capability is Off.
DENIAL_REASON: Final = "capability_off"
#: The audit reason when a closed step's credential calls a tool its step does not list.
CLOSED_STEP_DENIAL: Final = "closed_step_tool"
#: Audit reason for a call refused because this deployment lacks its capability's setup.
UNSET_REASON: Final = "capability_unset"


def _refusal(tool: str, key: str) -> str:
    return (
        f"{FEATURES[key].name} is turned off here, so {tool} can't run. Nothing was done. "
        f"{ask_to_turn_on(FEATURES[key])}"
    )


def _unset_refusal(tool: str, key: str) -> str:
    return (
        f"{FEATURES[key].name} isn't set up here yet, so {tool} can't run. Nothing was done. "
        "Ask whoever runs Daimon to set it up."
    )


def _pageless(settings: Settings, tenant_id: uuid.UUID) -> bool:
    """Whether pages are absent from the workspace or not set up on this server."""
    pages = FEATURES["artifacts"]
    return not in_workspace(pages, settings, tenant_id) or not server_setup_met(pages, settings)


def _watchless(settings: Settings, auth: AuthIdentity) -> bool:
    """Without pages, watches are Discord's alone, as before pages."""
    return auth.platform != "discord" and _pageless(settings, auth.tenant_id)


def absent_refusal(tool: str) -> str:
    """A tool whose feature does not exist in the caller's workspace (`in_workspace`)."""
    return f"{tool} isn't available here. Nothing was done."


_UNREADABLE: Final = (
    "Couldn't check whether this tool is turned on here. Nothing was done. Try again."
)


#: A provider that does not answer and an agent that is gone read the same (`read_agent_source`).
_AGENT_UNREAD: Final = (
    "Couldn't find this run's agent, or couldn't read it just now. Nothing was done. Try again, "
    "and if it stays like this, ask the routine's owner to start it again."
)


def _contained_refusal(decision: ContainedDecision | None, tool: str) -> str | None:
    """What a contained run is told of a tool it may not call now; None when it may. The run is
    gone only when its grant, fire, place or authority is, or its agent was archived: a tool
    turned off while it runs is one tool less. No provider shows an agent a tool that is off, so
    there are no words of an ordinary call for it, and these are those of a tool this place has
    not."""
    if decision is not None and decision.permits(DAIMON_SERVER_NAME, tool):
        return None
    if decision is not None and decision.undecided == "agent":
        return _AGENT_UNREAD
    # A run that may use nothing now is decided without its grant.
    if decision is None or (decision.grant is None and decision.undecided != "read"):
        return RUN_UNAVAILABLE
    return absent_refusal(tool) if decision.undecided is None else _UNREADABLE


def _origin_place(auth: AuthIdentity, origin: TurnOriginRow) -> FeaturePlace:
    return FeaturePlace.of(
        auth.tenant_id,
        origin.platform,
        origin.parent_channel_id,
        origin.thread_id,
        agent_id=origin.responder_ma_agent_id,
    )


async def caller_places(
    runtime: McpRuntime, auth: AuthIdentity, origin_context_id: object
) -> list[FeaturePlace]:
    """Where the call may run, from verified facts only: its turn origin, its routine, an
    agent-chat session's channel and agent, an agent key's agent and channel, or else the
    workspace.

    Several running turns of one session, when none is named, cannot be told apart. Turns
    in one channel and thread are one place; otherwise each place is returned and a gate
    treats the feature as Off if any of them has it Off.

    Raises when an agent-chat session's agent can't be found: a gate then refuses."""
    named = origin_context_id if isinstance(origin_context_id, str) else None
    origin = await get_verified_origin(runtime, auth, named)
    if origin is None:
        running = await list_running_origins(runtime, auth)
        if running:
            return list(dict.fromkeys(_origin_place(auth, found) for found in running))
    else:
        return [_origin_place(auth, origin)]
    if auth.routine_id is not None:
        async with runtime.session_factory() as session:
            routine = await get_routine(session, auth.routine_id, tenant_id=auth.tenant_id)
            tenant = await get_tenant(session, auth.tenant_id)
        if routine is not None and tenant is not None:
            # As its session's toolset reads it (`headless_runner.py`).
            return [routine_feature_place(routine, platform=tenant.platform)]
    if auth.workflow_run_id is not None:
        derived = auth.chat_agent_id
        agent = None if derived is None else await _key_agent_id(runtime, auth, derived)
        async with runtime.session_factory() as session:
            step = await bound_step(
                session,
                tenant_id=auth.tenant_id,
                run_id=auth.workflow_run_id,
                execution_id=auth.execution_id,
                agent_id=agent or "",
            )
            tenant = await get_tenant(session, auth.tenant_id)
        if step is not None and tenant is not None:
            return [routine_feature_place(step.subject, platform=tenant.platform)]
    if (chat := await _agent_chat_session(runtime, auth)) is not None:
        found, derived = chat
        # As its session's tools were chosen (`agent_chat.py`, `place_session`).
        agent_id = await _chat_agent_id(runtime, auth, derived)
        platform = auth.platform or "mcp"
        return [FeaturePlace.of(auth.tenant_id, platform, found.channel_id, agent_id=agent_id)]
    agent_id = None if auth.agent_id is None else await _key_agent_id(runtime, auth, auth.agent_id)
    return [
        FeaturePlace(auth.tenant_id, auth.platform or "", token_channel_id(auth), agent_id=agent_id)
    ]


async def _agent_chat_session(
    runtime: McpRuntime, auth: AuthIdentity
) -> tuple[AgentChatSession, uuid.UUID] | None:
    """The agent-chat session of a chat-execution credential, with its derived agent: the
    session whose recorded grant is the credential's, created by its account
    (`find_agent_chat_session`). None for every other caller, a chat thread's credential
    after its turn ended included, and for a session no send recorded yet."""
    own = (
        auth.agent_id is None
        and auth.routine_id is None
        and auth.execution_id is None
        and auth.workflow_run_id is None
    )
    derived = auth.chat_agent_id
    if not (auth.is_chat_execution and own and derived is not None and auth.chat_session_id):
        return None
    async with runtime.session_factory() as db:
        found = await find_agent_chat_session(
            db, grant=auth.chat_session_id, account_id=auth.account_id
        )
    return None if found is None else (found, derived)


async def _chat_agent_id(runtime: McpRuntime, auth: AuthIdentity, derived: uuid.UUID) -> str:
    """The agent an agent-chat session runs. Unlike an agent key's, a failed or empty lookup
    raises: its session's tools were chosen with that agent's tier, and leaving it out would
    drop an agent-tier Off without a word."""
    found = await _derived_agent_id(runtime, auth, derived)
    if found is None:
        raise LookupError("the agent of this agent-chat session wasn't found")
    return found


async def _key_agent_id(runtime: McpRuntime, auth: AuthIdentity, derived: uuid.UUID) -> str | None:
    """An agent key's own agent id, so its agent-tier values apply rather than the channel's.
    A failed lookup is logged and leaves the agent tier out, never refusing."""
    try:
        return await _derived_agent_id(runtime, auth, derived)
    except Exception:  # named boundary: the agent tier is extra; its lookup never refuses
        log.warning("capability_gate.key_agent_lookup_failed", exc_info=True)
        return None


@dataclass(frozen=True)
class ExecutingAgent:
    """The provider agent behind a derived agent uuid: its id and its name."""

    id: str
    name: str


async def find_executing_agent(
    runtime: McpRuntime, auth: AuthIdentity, derived: uuid.UUID
) -> ExecutingAgent | None:
    """The agent behind `derived`, read as fresh as the provider listing; None when there is
    none (deleted, archived or another tenant's). A self-hosted reply reads it the same way."""
    agent = await find_agent_by_derived_uuid_cached(
        runtime.client,
        runtime.resolver_cache,
        tenant_id=auth.tenant_id,
        agent_id=derived,
        records=runtime.session_factory,
    )
    if agent is None:
        return None
    return ExecutingAgent(agent.id, agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name)


async def _derived_agent_id(
    runtime: McpRuntime, auth: AuthIdentity, derived: uuid.UUID
) -> str | None:
    """The provider agent id behind a derived agent uuid, or None when there is none. Cached."""
    key = (auth.tenant_id, derived)
    if (cached := runtime.resolver_cache.derived_agent_ids.get(key)) is not None:
        return cached
    agent = await find_executing_agent(runtime, auth, derived)
    if agent is not None:
        runtime.resolver_cache.derived_agent_ids[key] = agent.id
    return None if agent is None else agent.id


_SEARCH_TOOL: Final = "search_tools"
#: True while `search_tools` reads the catalogue it ranks: it offers a chat-execution credential
#: only what its place allows, though `tools/list` stays whole for that credential.
_SEARCHING: Final[ContextVar[bool]] = ContextVar("capability_gate_searching", default=False)


def _lists_everything(auth: AuthIdentity) -> bool:
    """A chat-execution credential: its native turn checks the whole catalogue (`mint`)."""
    return auth.chat_agent_id is not None and auth.agent_id is None


async def _connection_cards_off(runtime: McpRuntime, auth: AuthIdentity) -> frozenset[str]:
    """The connection cards' tools, where the workspace has connections off: there the
    catalogue a provider was set up with stays as it was before connections."""
    if (platform := auth.platform) is None:
        return CONNECTION_CARD_TOOLS
    place = FeaturePlace(auth.tenant_id, platform)
    try:
        async with runtime.session_factory() as session:
            found = await feature_in(session, runtime.settings, place, "connections")
    except Exception:  # named boundary: the list stays whole; every call is still checked
        log.warning("capability_gate.list_read_failed", exc_info=True)
        return frozenset()
    return CONNECTION_CARD_TOOLS if hides_tools(found) else frozenset()


async def _loads_skills(runtime: McpRuntime, auth: AuthIdentity) -> bool:
    """Whether the calling session has skills left to load; no read without a session grant,
    and False when the read fails."""
    if auth.chat_session_id is None:
        return False
    try:
        return bool((await session_skills(runtime, auth)).skills)
    except Exception:  # named boundary: the loader stays hidden; its calls still refuse
        log.warning("capability_gate.loadable_read_failed", exc_info=True)
        return False


async def _in_agent_chat(runtime: McpRuntime, auth: AuthIdentity) -> bool:
    """Whether the credential is from an unplaced Discord agent chat with a personal
    registration in its workspace. A failed lookup keeps the tools hidden."""
    if (
        auth.platform != "discord"
        or auth.hold is not None
        or auth.requester_account_id is not None
        or not any(
            target.workspace_id == auth.external_id
            for target in personal_registrations(runtime.settings)
        )
    ):
        return False
    try:
        found = await _agent_chat_session(runtime, auth)
    except SQLAlchemyError:
        log.warning("capability_gate.agent_chat_read_failed", exc_info=True)
        return False
    return found is not None and found[0].channel_id is None


async def _after_company_data(
    runtime: McpRuntime, auth: AuthIdentity, tool: str, arguments: Mapping[str, Any]
) -> str | None:
    """The rule a paused call is answered by (`_agent_chat_safety`), held again on arrival.

    It also stops a call that was allowed just before the read was recorded."""
    call = ToolCall(
        tool_use_id="", server_name=DAIMON_SERVER_NAME, tool_name=tool, input=dict(arguments)
    )
    refusal = after_company_data_refusal(call)
    if refusal is None or (found := await _agent_chat_session(runtime, auth)) is None:
        return None
    async with runtime.session_factory() as db:
        read = await has_read_company_data(db, managed_session_id=found[0].managed_session_id)
    if not read:
        return None
    from daimon.adapters.mcp.tools.connection_use import kept_to_spaces  # it imports this module

    used = connection_used(call)
    return None if used is not None and await kept_to_spaces(runtime, auth, used) else refusal


_NO_STEP: Final = "This workflow step isn't running, so Daimon's tools can't run for it."


async def step_refusal(
    runtime: McpRuntime, auth: AuthIdentity, tool: str, args: Mapping[str, Any] | None
) -> str | None:
    """Why a provider step's own Daimon call is refused, by its step's decider
    (`agent_step.work_decider`) as its Managed Agents session refuses it: another step's id,
    editing automations, a tool its list leaves out, a write it may not make. None: allowed.
    Managed Agents decides in the session, so only a provider turn's credential (its registry
    row's surface) or a self-hosted harness's is decided here. An Action step's own-tool
    credential (`auth.action_step`) calls only its running step's own tool: one of Daimon's by
    name, or a read of a company data server through `use_tool`. A closed step's marked
    credential calls only tools a closed step may list, whatever runs; they make their own
    checks."""
    if auth.content_free:
        call = ToolCall(
            tool_use_id="", server_name=DAIMON_SERVER_NAME, tool_name=tool, input=dict(args or {})
        )
        if unwrap_daimon_call(call, frozenset({DAIMON_SERVER_NAME})).key not in CLOSED_TOOLS:
            return f"This step only uses its listed tools. {NOT_RUN}"
    if auth.action_step:
        if auth.workflow_run_id is None or auth.execution_id is None:
            return _NO_STEP
        async with runtime.session_factory() as session:
            allowed = await running_action_tool(
                session,
                tenant_id=auth.tenant_id,
                run_id=auth.workflow_run_id,
                step_id=auth.execution_id,
            )
            if allowed is None:
                return _NO_STEP
            if tool == "use_tool":
                policy = await declared_policy(session, runtime.settings, auth.tenant_id)
                named = [(args or {}).get("connection"), (args or {}).get("tool")]
                own = named == allowed.split("/", 1) and policy.data_tools.get(allowed) == "read"
            else:
                own = tool in ACTION_STEP_TOOLS and allowed == f"{DAIMON_SERVER_NAME}/{tool}"
        return None if own else "This workflow step calls only its own tool."
    if auth.workflow_run_id is None or not auth.server_decides_step:
        return None

    async def agent_id() -> str:
        found = auth.chat_agent_id and await _derived_agent_id(runtime, auth, auth.chat_agent_id)
        return found or ""  # no agent, so nothing is given to it

    step = await running_step_decider(
        runtime.session_factory,
        runtime.settings,
        tenant_id=auth.tenant_id,
        run_id=auth.workflow_run_id,
        execution_id=auth.execution_id,
        url=None,
        agent_id=agent_id,
        calls=runtime.connections,
    )
    if step is None:
        return _NO_STEP

    async def allow(_: ToolCall) -> ToolConfirmationResult:
        return ToolConfirmationResult(allow=True)

    call = ToolCall(
        tool_use_id=f"step-{uuid.uuid4()}",
        server_name=DAIMON_SERVER_NAME,
        tool_name=tool,
        input=dict(args or {}),
    )
    result = await step[1](PolicyApproval(decide=allow)).decide(call)
    return None if result.allow else result.deny_message or _NO_STEP


def _gated(tool: str) -> bool:
    """Whether a feature can take `tool` off a list: its own, or all of a merged tool's."""
    return server_gate_key(tool) is not None or tool in MERGED_TOOL_FEATURES


async def _refusal_for(
    runtime: McpRuntime, auth: AuthIdentity, tool: str, origin_context_id: object
) -> tuple[str, str] | None:
    """Why `tool`'s capability refuses it at the caller's place, with the audit reason."""
    # Off Discord the watch tools exist only where pages are on, as before pages.
    watch = tool in WATCH_TOOLS and auth.platform != "discord"
    if watch and _pageless(runtime.settings, auth.tenant_id):
        return absent_refusal(tool), UNSET_REASON
    key = server_gate_key(tool)
    if key is None:
        return None
    if not in_workspace(FEATURES[key], runtime.settings, auth.tenant_id):
        return absent_refusal(tool), UNSET_REASON
    if not server_setup_met(FEATURES[key], runtime.settings):
        return _unset_refusal(tool, key), UNSET_REASON
    second = second_gate(key)
    keys = (key, *(["artifacts"] if watch else ()), *([second] if second else ()))
    try:
        places = await caller_places(runtime, auth, origin_context_id)
        found = [
            await resolve_features(runtime.session_factory, runtime.settings, place, keys=keys)
            for place in places
        ]
    except Exception:  # named boundary: an unreadable feature refuses the call
        log.warning("capability_gate.read_failed", tool=tool, exc_info=True)
        return _UNREADABLE, DENIAL_REASON
    if any(hides_tools(place.get(key)) for place in found):
        return _refusal(tool, key), DENIAL_REASON
    if second and any(hides_tools(place.get(second)) for place in found):
        return _refusal(tool, second), DENIAL_REASON
    if watch and any(hides_tools(place.get("artifacts")) for place in found):
        return absent_refusal(tool), DENIAL_REASON
    return None


async def capability_refusal(
    runtime: McpRuntime, auth: AuthIdentity, tool: str, origin_context_id: str | None
) -> str | None:
    """Why `tool`'s capability refuses it here, recorded as a denial; None when it may run.

    A new own tool calls this with the older tool it resolved a call to, so the part it
    runs is gated as that tool is.
    """
    refusal = await _refusal_for(runtime, auth, tool, origin_context_id)
    if refusal is None:
        return None
    record_denial(refusal[1])
    return refusal[0]


class CapabilityGateMiddleware(Middleware):
    """Refuses a call to a tool whose capability is Off at the caller's place or not set up."""

    def __init__(self, runtime: McpRuntime) -> None:
        self._runtime = runtime

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        tool = context.message.name
        renamed = RENAMED_DAIMON_TOOLS.get(tool)
        if renamed is not None:
            # A conversation that began before the rename can still ask for the old
            # name. Say where the tool went instead of "unknown tool".
            raise ToolError(f"{tool} is now called {renamed}. Call {renamed} instead.")
        ctx = context.fastmcp_context
        auth = await ctx.get_state("auth") if ctx is not None else None
        if ctx is not None and isinstance(auth, AuthIdentity) and auth.contained_claim is not None:
            auth = await admitted_identity(
                self._runtime, auth, tool=tool, arguments=context.message.arguments
            )
            if refused := _contained_refusal(auth.contained_decision, tool):
                raise ToolError(refused)
            await ctx.set_state("auth", auth, serializable=False)
        if isinstance(auth, AuthIdentity) and (
            refused := await step_refusal(self._runtime, auth, tool, context.message.arguments)
        ):
            if auth.content_free:
                # Refused on purpose, so the audit says denied: an error would hide it.
                record_denial(CLOSED_STEP_DENIAL)
            raise ToolError(refused)
        # A changed or deleted routine has no place. Its previous private run cannot widen.
        if isinstance(auth, AuthIdentity) and auth.routine_id is not None:
            from daimon.adapters.mcp.tools._call_place import routine_privacy

            private = await routine_privacy(self._runtime, auth)
            if private is None:
                raise ToolError(RUN_UNAVAILABLE)
            if private and tool not in PRIVATE_DAIMON_TOOLS:
                raise ToolError(ONLY_TO_OWNER)
        if tool == _SEARCH_TOOL:
            token = _SEARCHING.set(True)
            try:
                return await call_next(context)
            finally:
                _SEARCHING.reset(token)
        if not isinstance(auth, AuthIdentity):
            return await call_next(context)
        if (
            tool in COMPANY_DATA_TOOLS
            and auth.daimon_tools is not None
            and tool not in auth.daimon_tools
        ):
            raise NotFoundError(f"Unknown tool: {tool!r}")
        arguments = context.message.arguments or {}
        if refused := await _after_company_data(self._runtime, auth, tool, arguments):
            raise ToolError(refused)
        if refusal := await self._off_here(auth, tool, arguments):
            record_denial(refusal[1])
            raise ToolError(refusal[0])
        try:
            return await call_next(context)
        except ProxiedApprovalRefused as refused:
            # It sends the caller to the tool's listed name, and a tool that is Off here is
            # not listed. The call stays refused; a caller limited to its room keeps that text.
            limited = auth.hold is not None or auth.foreign_home_id is not None
            if limited or not (off := await self._off_here(auth, refused.tool, refused.arguments)):
                raise
            record_denial(off[1])
            raise ToolError(off[0]) from None

    async def _off_here(
        self, auth: AuthIdentity, tool: str, arguments: Mapping[str, Any]
    ) -> tuple[str, str] | None:
        """The words and reason that refuse this call here. A new own tool is refused only
        when every older tool its call can stand for is Off; the tool checks the one it
        resolves to (`capability_refusal`)."""
        refusals = [
            await _refusal_for(self._runtime, auth, part, arguments.get("origin_context_id"))
            for part in sorted(candidate_old_names(tool, arguments) or {tool})
        ]
        return refusals[0] if all(refusal is not None for refusal in refusals) else None

    async def on_list_tools(
        self,
        context: MiddlewareContext[mt.ListToolsRequest],
        call_next: CallNext[mt.ListToolsRequest, Sequence[Tool]],
    ) -> Sequence[Tool]:
        tools = await call_next(context)
        ctx = context.fastmcp_context
        auth = await ctx.get_state("auth") if ctx is not None else None
        if not isinstance(auth, AuthIdentity):
            return tools
        if auth.contained_claim is not None:
            from daimon.adapters.mcp.contained_access import visible_identity

            visible = await visible_identity(
                self._runtime,
                auth,
                server=DAIMON_SERVER_NAME,
            )
            tools = [tool for tool in tools if visible is not None and tool.name in visible]
        private = False
        if auth.routine_id is not None:
            from daimon.adapters.mcp.tools._call_place import routine_privacy

            verified = await routine_privacy(self._runtime, auth)
            if verified is None:
                if auth.contained_claim is not None:
                    mark_undecided("place")
                return []
            private = verified
        settings = self._runtime.settings
        unset = gated_tools(
            k
            for k in GATED_KEYS
            if not server_setup_met(FEATURES[k], settings)
            or not in_workspace(FEATURES[k], settings, auth.tenant_id)
        )
        tools = [t for t in tools if t.name not in unset or not _gated(t.name)]
        # Listed only where the agent's own tool list names them, so no list ever changes;
        # any other agent finds them by search, in an agent chat alone.
        if auth.daimon_tools is not None or not (
            _SEARCHING.get() and await _in_agent_chat(self._runtime, auth)
        ):
            hidden = COMPANY_DATA_TOOLS - (auth.daimon_tools or frozenset())
            tools = [t for t in tools if t.name not in hidden]
        pageless = _pageless(settings, auth.tenant_id)
        if _watchless(settings, auth):
            tools = [t for t in tools if t.name not in WATCH_TOOLS]
        if _lists_everything(auth) and not _SEARCHING.get():
            # The skill loader is found by search only, so the catalogue stays as it was. A
            # private job has no search: it lists the loader where it has skills to load.
            absent = await _connection_cards_off(self._runtime, auth)
            # A contained run's list above already says whether it has the loader.
            if auth.contained_claim is None and not (
                private and await _loads_skills(self._runtime, auth)
            ):
                absent |= SKILL_LOADER_TOOLS
            tools = [t for t in tools if t.name not in absent]
            return [without_pages(t) for t in tools] if pageless else tools
        try:
            places = await caller_places(self._runtime, auth, None)
            found = [
                await resolve_features(
                    self._runtime.session_factory,
                    self._runtime.settings,
                    place,
                    keys=(*GATED_KEYS, *DYNAMIC_KEYS),
                )
                for place in places
            ]
        except Exception:  # named boundary: the list stays whole; every call is still checked
            log.warning("capability_gate.list_read_failed", exc_info=True)
            found = []
        dynamic = any(place.get(key).value == DYNAMIC for place in found for key in DYNAMIC_KEYS)
        # Only a session with skills left to load sees the loader (`tools/skill_loading.py`),
        # and its session is read only where a skill feature is Dynamic now. So a conversation
        # started under Dynamic whose place later leaves it no longer finds the loader by
        # search, but a direct call still serves its recorded skills.
        if auth.contained_claim is None and (
            not dynamic or not await _loads_skills(self._runtime, auth)
        ):
            tools = [t for t in tools if t.name not in SKILL_LOADER_TOOLS]
        # Where pages are absent or off, the watch tools never name pages, and off Discord
        # they are gone, as without pages.
        if pageless or any(hides_tools(place.get("artifacts")) for place in found):
            tools = [
                without_pages(t)
                for t in tools
                if auth.platform == "discord" or t.name not in WATCH_TOOLS
            ]
        if not found:
            return tools
        off = gated_tools(
            key for key in GATED_KEYS if any(hides_tools(place.get(key)) for place in found)
        )
        return [t for t in tools if t.name not in off or not _gated(t.name)]
