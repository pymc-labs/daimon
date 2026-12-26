"""The Daimon tool calls on record in the conversation a call came from.

A tool that acts only on a person's approval proves it here, whatever runs the
agent. A Managed Agents conversation's record is its session's events. A
self-hosted agent's is Daimon's own journal: the harness's calls and the host's
record of each answer (`selfhosted_state.decision_event`), so nothing is asked
of Anthropic.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from typing import cast

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.harness_call import HarnessCall, harness_call
from daimon.adapters.mcp.resource_ports import mcp_scope, retrieve_session
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_PRIVATE_DM,
    MA_METADATA_KEY_TENANT,
)
from daimon.core.stores import mux_state
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.selfhosted_answering import answering_binding
from daimon.core.stores.thread_sessions import get_live_thread_session
from daimon.core.thread_release import caller_slot
from daimon.core.tool_safety import DAIMON_SERVER_NAME, PROXY_TOOL_NAME
from daimon.core.turn.io import turn_io
from daimon.core.turn.selfhosted_state import DECISION_EVENT, DECISION_REVISION, call_key
from fastmcp.exceptions import ToolError
from mux.contracts.events import ToolResultPayload, ToolUsePayload
from mux.contracts.resources import ProviderBinding
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True)
class RecordedCall:
    id: str
    tool: str
    arguments: dict[str, JsonValue]
    approved: bool
    at: datetime | None = None
    """When the agent made the call, before any card for it was written."""
    done: bool = False
    """It has its result, so it is not the call running now."""


@dataclass(frozen=True)
class ConversationCalls:
    session_id: str
    metadata: dict[str, str]
    calls: tuple[RecordedCall, ...]
    late_auto_calls: bool = False
    """A call that runs without a pause can reach Daimon before the record shows it."""
    call_key: str | None = None
    """The harness call this request runs (`harness_call`), for a self-hosted conversation."""
    agent_id: str | None = None
    agent_version: int | None = None
    """The agent record the conversation runs on, its version, environment and model."""
    environment_id: str | None = None
    model: str | None = None


def _daimon_call(
    name: str, arguments: dict[str, JsonValue]
) -> tuple[str, dict[str, JsonValue]] | None:
    """The Daimon tool a call names and its arguments, through the `call_tool` proxy too."""
    if name != PROXY_TOOL_NAME:
        return name, arguments
    inner, given = arguments.get("name"), arguments.get("arguments") or {}
    return (inner, given) if isinstance(inner, str) and isinstance(given, dict) else None


def _is(call: RecordedCall, requested: HarnessCall) -> bool:
    return (call.tool, call.arguments) == (requested.tool, requested.arguments)


async def get_conversation_calls(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow
) -> ConversationCalls:
    """The Daimon calls in ``origin``'s conversation, run by the turn's own agent."""
    journal = await journal_calls(runtime, auth, origin)
    if journal is not None:
        return journal
    if auth.anthropic_disabled:
        # A self-hosted turn's conversation is never read from Anthropic.
        raise ToolError("The original conversation is unavailable.")
    async with runtime.session_factory() as db:
        live = await get_live_thread_session(
            db,
            tenant_id=auth.tenant_id,
            platform=origin.platform,
            thread_id=origin.thread_id,
            account_id=auth.account_id,
        )
    if live is None:
        raise ToolError("The original conversation is unavailable.")
    parent = await retrieve_session(runtime.client, live.ma_session_id, scope=mcp_scope(auth))
    if parent.agent.id != origin.responder_ma_agent_id:
        raise ToolError("The conversation's agent changed. Try again there.")
    events = await turn_io(runtime.client, parent.id, scope=mcp_scope(auth)).replay()
    approvals = {
        e.tool_use_id for e in events if e.type == "user.tool_confirmation" and e.result == "allow"
    }
    results = {e.mcp_tool_use_id for e in events if e.type == "agent.mcp_tool_result"}
    calls = tuple(
        RecordedCall(
            e.id, *call, approved=e.id in approvals, at=e.processed_at, done=e.id in results
        )
        for e in events
        if e.type == "agent.mcp_tool_use"
        and e.mcp_server_name == DAIMON_SERVER_NAME
        and (call := _daimon_call(e.name, cast(dict[str, JsonValue], e.input))) is not None
    )
    return ConversationCalls(
        parent.id,
        dict(parent.metadata),
        calls,
        agent_id=parent.agent.id,
        agent_version=parent.agent.version,
        environment_id=parent.environment_id,
    )


async def journal_calls(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow
) -> ConversationCalls | None:
    """The calls in ``origin``'s conversation when a self-hosted agent holds it, else None."""
    slot = caller_slot(
        tenant_id=auth.tenant_id,
        platform=origin.platform,
        channel_id=origin.parent_channel_id,
        thread_id=origin.session_thread_id,
        account_id=auth.account_id,
    )
    async with runtime.session_factory() as db:
        binding, answered = await answering_binding(
            db, slot.thread, str(auth.account_id), origin.responder_ma_agent_id
        )
        if binding is None:
            return None
        if not answered:
            raise ToolError("The conversation's agent changed. Try again there.")
        return await _journal_calls(db, auth, binding)


async def _journal_calls(
    db: AsyncSession, auth: AuthIdentity, binding: ProviderBinding
) -> ConversationCalls:
    """The one call still running in a self-hosted conversation that this request is, read
    from the running turn's events alone.

    The harness names the call in the request (`harness_call`); it counts only with the
    tool and arguments on record, so no other call, a worker's or one through the
    `call_tool` proxy, can use its approval. A call's approval is a person's Approve on
    Daimon's card, journaled by the host after that call; an allow the host gave alone is
    none. A call with a result is over, so neither proves another launch.
    """
    session_id = binding.native_refs["session"]
    running: dict[str, RecordedCall] = {}
    after = await mux_state.running_turn_start(db, session_id)
    while events := await mux_state.read_events(db, session_id, after=after):
        for event in events:
            # A worker's calls are its own: keyed with their thread, as its approvals are.
            if event.type == "agent.tool_use":
                use = ToolUsePayload.model_validate(event.payload)
                key = call_key(use.call_id, event.thread_id)
                server, _, name = use.tool_name.partition("/")
                call = _daimon_call(name, dict(use.input)) if server == DAIMON_SERVER_NAME else None
                running.pop(key, None)
                if call is not None:
                    running[key] = RecordedCall(key, *call, approved=False, at=event.observed_at)
            elif event.type == "agent.tool_result":
                result = ToolResultPayload.model_validate(event.payload)
                running.pop(call_key(result.call_id, event.thread_id), None)
            elif (
                event.type == DECISION_EVENT
                and event.native.api_revision == DECISION_REVISION
                and event.payload.get("decision") == "allow"
                and event.payload.get("on_card") is True
                and (
                    call := running.get(
                        call_key(str(event.payload.get("call_id")), event.thread_id)
                    )
                )
                is not None
            ):
                running[call.id] = replace(call, approved=True)
        after = events[-1].sequence
    requested = harness_call.get()
    found = None if requested is None else running.get(requested.key)
    if requested is not None and found is not None and not _is(found, requested):
        requested = found = None  # the call on record is another one
    metadata = {
        MA_METADATA_KEY_TENANT: str(auth.tenant_id),
        MA_METADATA_KEY_ACCOUNT: str(auth.account_id),
    }
    if auth.slack_turn_context_id is not None:
        metadata[MA_METADATA_KEY_PRIVATE_DM] = str(auth.slack_turn_context_id)
    refs = binding.native_refs
    return ConversationCalls(
        session_id,
        metadata,
        () if found is None else (found,),
        late_auto_calls=True,
        call_key=None if requested is None else requested.key,
        agent_id=refs.get("agent"),
        agent_version=int(refs["agent_revision"]) if "agent_revision" in refs else None,
        environment_id=refs.get("environment"),
        model=refs.get("model"),
    )
