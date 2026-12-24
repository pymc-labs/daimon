"""Which agent calls, in which turn, and who asks in it now.

Read afresh for every call from the credential Daimon signed and the turn record it wrote,
in one database session. The person is the turn's own asker: never the credential's account
alone (in a shared hosted thread that is the thread's), and never anyone a tool's input
names; nor is a shared hosted thread's asker one whose own sign-in is used. Nobody asks in a
routine, a watch, a timer, a page's question, a helper's turn, an agent chat or an eval, and
with two live turns in one session nobody can tell who does. An agent chat is still its
person's own message, from their coding tool, so their own sign-in may be used in it.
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
from daimon.core.connections.agent_use import AgentTurn, agent_chat_turn, routine_turn, turn_of
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores import session_settle_state as settle_state
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.workflows.agent_step import StepLimits, running_step_limits
from daimon.core.workflows.connected import turn_of_run
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, slots=True)
class Asking:
    """The agent's running turn. `turn.person` asks, None when nobody does; `origin` is the
    turn's record, None outside a chat turn; `step` is the workflow step it runs, if one."""

    turn: AgentTurn
    origin: TurnOriginRow | None
    step: StepLimits | None = None


async def _agent_chat(
    session: AsyncSession, auth: AuthIdentity, origin: TurnOriginRow | None
) -> tuple[CallPlace, bool] | None:
    """Where the agent chat that calls answers, and whether an agent key sent its message; None
    for any other run. A Claude session is found by its credential's grant, another provider's
    by its turn. A key made in a channel speaks there."""
    grant, person = auth.chat_session_id, auth.account_id
    if auth.hold is not None or not grant:
        return None
    if origin is None:
        found = await settle_state.find_agent_chat_session(session, grant=grant, account_id=person)
        if found is None:
            return None
        room = found.channel_id
        signed_in = await settle_state.is_agent_chat_signed_in(
            session, managed_session_id=found.managed_session_id
        )
    else:
        chat_id = conversation_of_scope(origin.thread_id)
        if chat_id is None:
            return None
        row = await conversations.get(session, tenant_id=auth.tenant_id, conversation_id=chat_id)
        if row is None or row.account_id != person or row.isolated:
            return None
        room = None if row.channel_id.startswith(CHANNEL_SCOPE_PREFIX) else row.channel_id
        signed_in = row.sender is not None and row.sender.signed_in_person
    if room is None:
        return of_personal(auth.tenant_id, person=person), not signed_in
    app = auth.platform or ""
    return of_bound_key(auth.tenant_id, platform=app, person=person, room=room, held=None), True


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
        if chat is not None:
            place, by_key = chat
            return Asking(await agent_chat_turn(session, place, agent_id, by_key=by_key), origin)
        return Asking(await routine_turn(session, place, agent_id), None)


__all__ = ["Asking", "live_asker"]
