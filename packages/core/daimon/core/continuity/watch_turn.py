"""A watch turn runs only on a session whose every capability-bearing field is
in an explicit allowlist. Any field that is set but not allowlisted (skills,
multiagent, or anything added later) refuses the turn before any provider
mutation. Tools are kept by allowlist (reviewed, explicitly named read tools),
not removed by denylist. Unlisted tools are disabled, and every retained tool
must pause for the current read/report decision."""

from __future__ import annotations

import re
import uuid
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Literal

import structlog
from anthropic.types.beta import BetaManagedAgentsSession
from daimon.core.stores.direct_messages import DM_SCOPE_PREFIX
from daimon.core.stores.domain import (
    TaskContinuationRow,
    TurnOriginRow,
    WatchFiringRow,
    WatchRow,
)
from daimon.core.stores.turn_origins import get_active_origin
from daimon.core.stores.watches import (
    get_firing,
    get_watch,
    live_conversation,
    pause_watch,
    watch_seed,
)
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall, ToolSafetyPolicy, classify_tool
from daimon.core.turn import unattended_capabilities as capabilities
from daimon.core.turn.admission import Admission
from daimon.core.turn.approvals import RuleLookup, unattended_decider
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.posture import PolicyApproval, ToolConfirmationResult
from daimon.core.turn_origin import current_execution_origin_id
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.core.features.model_input import SessionToolset

_log = structlog.get_logger(__name__)


def watch_delivery_scope(watch: WatchRow) -> Literal["dm", "new_thread", "thread"]:
    """The watch delivery branch shared by dispatch and switch preview."""
    return watch.delivery


def read_report_policy(policy: ToolSafetyPolicy) -> ToolSafetyPolicy:
    # Keep denials and write pins; discard grants that widen watch authority.
    return ToolSafetyPolicy(
        enabled=True,
        agent_rules=policy.agent_rules,
        denied=policy.denied,
        effects={key: value for key, value in policy.effects.items() if value == "write"},
    )


def watch_posture(
    policy: ToolSafetyPolicy, *, rules_for: RuleLookup | None = None
) -> PolicyApproval:
    strict = read_report_policy(policy)
    decide = unattended_decider(strict, rules_for=rules_for)

    async def read_only(call: ToolCall) -> ToolConfirmationResult:
        if call.server_name in (DAIMON_SERVER_NAME, "sandbox"):
            return ToolConfirmationResult(allow=False, deny_message="Watches only read and report.")
        assert call.server_name is not None  # Shared capability_posture refused native calls.
        if classify_tool(strict, server_name=call.server_name, tool_name=call.tool_name) != "read":
            return ToolConfirmationResult(allow=False, deny_message="Watches refuse writes.")
        return await decide(call)

    return capabilities.capability_posture(PolicyApproval(decide=read_only))


async def require_watch_send(
    sessions: async_sessionmaker[AsyncSession],
    row: TaskContinuationRow,
    admission: Admission,
    *,
    session_id: str,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
) -> None:
    origin_id = current_execution_origin_id.get()
    if origin_id is None:
        raise AdmissionDenied(reason="invoker_not_allowed")
    async with sessions() as db:
        seed = await watch_seed(db, row, now=datetime.now(UTC))
        firing = await get_firing(db, row.idempotency_key)
        watch = None if firing is None else await get_watch(db, firing.watch_id)
        origin = await get_active_origin(
            db,
            origin_id=origin_id,
            tenant_id=tenant_id,
            account_id=admission.account_id,
            platform=platform,
            now=datetime.now(UTC),
        )
        live = (
            None
            if origin is None
            else await live_conversation(
                db,
                tenant_id=tenant_id,
                platform=platform,
                channel_id=origin.parent_channel_id,
                thread_id=thread_id,
                account_id=admission.account_id,
                agent_id=admission.agent.id,
            )
        )

    if (
        seed is None
        or firing is None
        or origin is None
        or origin.attended
        or live is None
        or live.session_id != session_id
        # A self-hosted turn's grant is its own origin's (`bind_execution_session`).
        or not (
            live.selfhosted
            or (origin.chat_session_id and live.chat_session_id == origin.chat_session_id)
        )
        or origin.responder_ma_agent_id != admission.agent.id
        or watch is None
        or (row.tenant_id, row.platform, row.requester_account_id, row.target_ma_agent_id)
        != (tenant_id, platform, admission.account_id, admission.agent.id)
    ):
        raise AdmissionDenied(reason="invoker_not_allowed")
    if not watch_delivery_place(
        row, watch, firing, origin, session_id=session_id, thread_id=thread_id
    ):
        raise AdmissionDenied(reason="invoker_not_allowed")


def watch_delivery_place(
    row: TaskContinuationRow,
    watch: WatchRow,
    firing: WatchFiringRow,
    origin: TurnOriginRow,
    *,
    session_id: str,
    thread_id: str,
) -> bool:
    """The live send and contained call agree on the report's delivery place."""
    if watch.delivery == "dm":
        # A private scope of the owner's, on the session this firing made and recorded.
        place_ok = (
            thread_id.startswith(DM_SCOPE_PREFIX)
            and (origin.parent_channel_id, origin.thread_id) == (thread_id, thread_id)
            and firing.delivery_session_id == session_id
        )
    elif watch.delivery == "new_thread":
        # The thread this firing made, under the watch's own parent, on its live session.
        place_ok = firing.delivery_thread_id == thread_id == row.thread_id and (
            origin.parent_channel_id,
            origin.thread_id,
        ) == (row.parent_channel_id, thread_id)
    else:
        place_ok = (
            watch.session_id == session_id
            and row.thread_id == thread_id
            and (origin.parent_channel_id, origin.thread_id) == (row.parent_channel_id, thread_id)
        )
    return place_ok


def validate_watch_snapshot(snapshot: BetaManagedAgentsSession) -> None:
    """Shared watch policy plus refusal of duplicate server toolsets."""
    allowed = capabilities.capability_policy("watch")
    if allowed.allow_builtins or allowed.allow_skills:
        raise AdmissionDenied(reason="backend_unsupported")
    capabilities.require_allowed_capabilities(snapshot, allow_skills=allowed.allow_skills)
    _require_one_toolset_each(capabilities.SessionToolConfig.of(snapshot))


def _require_one_toolset_each(config: capabilities.SessionToolConfig) -> None:
    servers = [tool["mcp_server_name"] for tool in config.tools if tool["type"] == "mcp_toolset"]
    if len(servers) != len(set(servers)):
        raise AdmissionDenied(reason="backend_unsupported")


def named_reads(
    config: capabilities.SessionToolConfig, policy: ToolSafetyPolicy
) -> frozenset[capabilities.ServerTool]:
    """The tools a report may have, on every provider: the ones its agent names, each turned on,
    of a server it still has, whose name says that they read. One that only its server's default
    turns on is not among them."""
    strict = read_report_policy(policy)
    servers = {server["name"] for server in config.mcp_servers}
    return frozenset(
        capabilities.ServerTool(tool["mcp_server_name"], named["name"])
        for tool in config.tools
        if tool["type"] == "mcp_toolset" and tool["mcp_server_name"] in servers
        for named in tool.get("configs") or ()
        if named["enabled"]
        and re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", named["name"])
        and classify_tool(strict, server_name=tool["mcp_server_name"], tool_name=named["name"])
        == "read"
    )


def report_tools(
    agent: BetaManagedAgentsAgent,
    policy: ToolSafetyPolicy,
    *,
    hidden_mcp_server_names: frozenset[str],
    toolset: SessionToolset,
    public_url: str | None,
) -> capabilities.SessionToolConfig:
    """What a report of `agent` has where its provider makes no session first: the `named_reads`
    of the session it would be made with here (`session_tools`), cut as `watch_capabilities` cuts
    that session, without Daimon's own server, whose calls a report is refused anyway.

    Tools and servers that a session is refused for are refused here too. No rule is read here
    and none leaves a tool out: the caller must ask the agent's rule for each tool before it
    grants that read. The caller settles first that the run has no skills and that its agent is
    no coordinator (`require_allowed_capabilities`). A session's maker also passes which calls
    ask, which changes no report, and the names of older memory servers: there it drops a
    reader that is named twice, and here the whole list is refused."""
    from daimon.core.session_snapshot import session_mcp_servers, session_tools

    tools = session_tools(
        agent,
        hidden_mcp_server_names,
        tool_safety=policy,
        public_url=public_url,
        toolset=toolset,
        has_skills=False,
    )
    servers = session_mcp_servers(
        agent, hidden_mcp_server_names, tool_safety=policy, public_url=public_url, toolset=toolset
    )
    config = capabilities.SessionToolConfig(
        tools=[tool.model_dump(mode="json") for tool in tools],
        mcp_servers=[server.model_dump(mode="json") for server in servers],
    )
    capabilities.require_reviewed_tools(config)
    _require_one_toolset_each(config)
    config = replace(
        config, mcp_servers=[s for s in config.mcp_servers if s["name"] != DAIMON_SERVER_NAME]
    )
    return _servers_only(
        capabilities.unattended_tools(
            config,
            read_report_policy(policy),
            public_url=public_url,
            tool_allowlist=named_reads(config, policy),
        )
    )


def _servers_only(config: capabilities.SessionToolConfig) -> capabilities.SessionToolConfig:
    return capabilities.SessionToolConfig(
        tools=[tool for tool in config.tools if tool["type"] == "mcp_toolset"],
        mcp_servers=config.mcp_servers,
    )


async def watch_capabilities(
    snapshot: BetaManagedAgentsSession,
    policy: ToolSafetyPolicy,
    *,
    public_url: str | None,
    sessions: async_sessionmaker[AsyncSession] | None,
    tenant_id: uuid.UUID,
) -> capabilities.ConstrainedSession:
    """Prepare enabled named reads through the shared policy, before mutation."""
    validate_watch_snapshot(snapshot)
    constrained = await capabilities.constrain_capabilities(
        snapshot,
        read_report_policy(policy),
        public_url=public_url,
        session_factory=sessions,
        tenant_id=tenant_id,
        allow_skills=capabilities.capability_policy("watch").allow_skills,
        tool_allowlist=named_reads(capabilities.SessionToolConfig.of(snapshot), policy),
    )
    send = _servers_only(constrained.send)
    return capabilities.ConstrainedSession(
        send=send, original=constrained.original, changed=send != constrained.original
    )


#: What the owner reads when a watch pauses because they lost the place it reports in.
LOST_ACCESS = "Watch paused: you can no longer post where it reports."


async def pause_for_lost_access(
    sessions: async_sessionmaker[AsyncSession],
    row: TaskContinuationRow,
    reason: str = LOST_ACCESS,
) -> AdmissionDenied:
    """Pause the watch `row` fired for: its owner proved to lose the reporting place. A watch
    its owner paused or changed since it fired is left as it is.

    Returns the refusal that settles the wake; a chat adapter's per-report recheck raises it.
    It stands also when the pause cannot be written: the next report is refused at its start,
    and pauses the watch then."""
    try:
        async with sessions.begin() as db:
            firing = await get_firing(db, row.idempotency_key)
            if firing is not None:
                await pause_watch(db, firing.watch_id, reason=reason, at_revision=firing.revision)
    except Exception as error:
        _log.warning(
            "watch_report.pause_failed",
            tenant_id=str(row.tenant_id),
            row_id=str(row.id),
            error=type(error).__name__,
        )
    return AdmissionDenied(reason="invoker_not_allowed")
