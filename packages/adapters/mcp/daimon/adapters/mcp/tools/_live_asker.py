"""Which agent calls, in which turn, and for whom.

Read afresh for every call from the credential Daimon signed and the turn record it wrote,
in one database session. The person is the turn's own asker: never the credential's account
alone (in a shared hosted thread that is the thread's), and never anyone a tool's input
names. A routine, a watch or a workflow's step runs for its owner or the person it runs as,
and an agent chat for the person whose coding tool sent the message; with two live turns in
one session nobody can tell whom it is for. `AgentTurn.asks` says whether that person is
there to answer a card.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.capability_gate import find_executing_agent
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._call_place import placed_turn
from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX
from daimon.core.agent_chat_turns import conversation_of_scope
from daimon.core.call_place import CallPlace, of_bound_key, of_personal
from daimon.core.connections.agent_safety import inner_verdict
from daimon.core.connections.agent_use import AgentTurn, owner_turn, turn_of
from daimon.core.connections.calls import ByAgent, CallDeps
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores import session_settle_state as settle_state
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.workflows.agent_step import StepLimits, running_step_limits
from daimon.core.workflows.connected import turn_of_run
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, slots=True)
class Asking:
    """The agent's running turn. `turn.person` is for whom it runs; `origin` is the
    turn's record, None outside a chat turn; `step` is the workflow step it runs, if one."""

    turn: AgentTurn
    origin: TurnOriginRow | None
    step: StepLimits | None = None


async def _agent_chat(
    session: AsyncSession, auth: AuthIdentity, origin: TurnOriginRow | None
) -> CallPlace | None:
    """Where the agent chat that calls answers; None for any other run. A Claude
    session is found by its credential's grant, another provider's by its turn. A key made in a
    channel speaks there."""
    grant, person = auth.chat_session_id, auth.account_id
    if auth.hold is not None or not grant:
        return None
    if origin is None:
        found = await settle_state.find_agent_chat_session(session, grant=grant, account_id=person)
        if found is None:
            return None
        room = found.channel_id
    else:
        chat_id = conversation_of_scope(origin.thread_id)
        if chat_id is None:
            return None
        row = await conversations.get(session, tenant_id=auth.tenant_id, conversation_id=chat_id)
        if row is None or row.account_id != person or row.isolated:
            return None
        room = None if row.channel_id.startswith(CHANNEL_SCOPE_PREFIX) else row.channel_id
    if room is None:
        return of_personal(auth.tenant_id, person=person)
    app = auth.platform or ""
    return of_bound_key(auth.tenant_id, platform=app, person=person, room=room, held=None)


async def _step(
    runtime: McpRuntime, auth: AuthIdentity, agent_id: uuid.UUID, run_id: uuid.UUID
) -> Asking | None:
    """The workflow step the credential is for, while it runs."""
    step = await running_step_limits(
        runtime.session_factory,
        runtime.settings,
        tenant_id=auth.tenant_id,
        run_id=run_id,
        execution_id=auth.execution_id,
    )
    agent = await find_executing_agent(runtime, auth, agent_id)
    if step is None or agent is None:
        return None
    held = None if auth.hold is None else auth.hold.channel_id
    async with runtime.session_factory() as session:
        return Asking(await turn_of_run(session, step.work, agent.id, held=held), None, step)


async def live_asker(runtime: McpRuntime, auth: AuthIdentity) -> Asking | None:
    """The agent's own turn; None for a caller that is no agent at work, such as an agent key
    held by a person or an operator."""
    if auth.chat_agent_id is None or auth.agent_id is not None or auth.is_operator:
        return None
    if auth.workflow_run_id is not None:
        return await _step(runtime, auth, auth.chat_agent_id, auth.workflow_run_id)
    async with runtime.session_factory() as session:
        place, origin = await placed_turn(runtime, auth, session=session)
        if auth.eval_item_id is not None:  # it checks the agent, for nobody
            place = CallPlace.unknown(auth.tenant_id, place.platform)
        alone = auth.fire_bound or auth.eval_item_id is not None
        chat = None if alone else await _agent_chat(session, auth, origin)
        if origin is not None and not alone and chat is None:
            shared = auth.requester_account_id is not None
            now = datetime.now(UTC)
            return Asking(await turn_of(session, origin, place, now=now, shared=shared), origin)
    if origin is not None:
        agent_id = origin.responder_ma_agent_id
    elif (agent := await find_executing_agent(runtime, auth, auth.chat_agent_id)) is not None:
        agent_id = agent.id
    else:
        return None
    async with runtime.session_factory() as session:
        turn = await owner_turn(session, place if chat is None else chat, agent_id)
    return Asking(turn, None if chat is None else origin)


def reader_of(deps: CallDeps, asking: Asking | None) -> ByAgent | None:
    """Who a server that answers per person is told is reading, where an agent shows what it
    lists: the agent where it was asked, as a room reads the answer. None for no agent's turn."""
    if asking is None:
        return None
    policy = deps.settings.tool_safety
    return ByAgent(asking.turn, inner_verdict(deps.upstream.sessions, policy, asking.turn))


__all__ = ["Asking", "live_asker", "reader_of"]
