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
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Literal

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.connector_relay import relay_turn, run_credential
from daimon.adapters.mcp.middleware.capability_gate import find_executing_agent
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._call_place import placed_turn
from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX
from daimon.core.agent_chat_turns import conversation_of_scope
from daimon.core.call_place import CallPlace, of_bound_key, of_personal
from daimon.core.connections.agent_safety import inner_verdict, step_verdict
from daimon.core.connections.agent_use import AgentTurn, owner_turn, turn_of
from daimon.core.connections.calls import ByAgent, CallDeps, Verdict
from daimon.core.connections.decide import Rule
from daimon.core.connections.model import Offered, Reach
from daimon.core.door_decision import ReadRefused
from daimon.core.door_routine import dm_routine, prove_dm_routine
from daimon.core.features.snapshot import deployment_on
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import TEMPLATE_TURN_PROVIDERS, SessionCredential
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores import session_settle_state as settle_state
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.mux_state import database_clock
from daimon.core.stores.turn_origins import read_execution_origin
from daimon.core.tool_safety import ToolSafetyPolicy, ToolVerdict
from daimon.core.workflows.agent_step import StepLimits, running_action_limits, running_step_limits
from daimon.core.workflows.connected import turn_of_run
from fastmcp.server.dependencies import get_access_token
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession

type Fire = tuple[SessionCredential, TurnOriginRow]
"""What a private job's proven run on another provider calls a data server with, and its record."""


@dataclass(frozen=True, slots=True)
class Asking:
    """The agent's running turn. `turn.person` is for whom it runs; `origin` is the
    turn's record, None outside a chat turn; `step` is the workflow step it runs, if one;
    `fire` is a private job's proven run, if it is one on another provider."""

    turn: AgentTurn
    origin: TurnOriginRow | None
    step: StepLimits | None = None
    fire: Fire | None = None


async def _hosted_dm_fire(
    runtime: McpRuntime, auth: AuthIdentity, session: AsyncSession
) -> Fire | Literal[False] | None:
    """The connection uses the same credential and routine proof as the company data door. None
    for any other run, False for one without its proof."""
    if (
        auth.routine_id is None
        or auth.token_label not in TEMPLATE_TURN_PROVIDERS
        or not deployment_on(runtime.settings, "provider_dm_signing", auth.platform or "")
    ):
        return None
    token = get_access_token()
    claims = token.claims if token is not None else {}
    turn = relay_turn(claims)
    found = run_credential(claims, turn, None, dm_facts=True)
    if (
        not isinstance(found, SessionCredential)
        or found.session_kind != "private"
        or found.routine_execution is None
        or turn is None
        or turn.held
        or turn.shared
    ):
        return False
    credential, claim = replace(found, connection=True), found.routine_execution
    origin = await read_execution_origin(
        session,
        tenant_id=credential.tenant_id,
        account_id=credential.account_id,
        grant=credential.grant,
        lock="none",
    )
    if isinstance(origin, str) or str(origin.id) != credential.grant:
        return False
    try:
        routine = await dm_routine(session, credential, claim)
        await prove_dm_routine(
            session,
            settings=runtime.settings,
            credential=credential,
            claim=claim,
            routine=routine,
            origin=origin,
            tool_name="",
            now=await database_clock(session),
        )
    except ReadRefused:
        return False
    return credential, origin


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
    runtime: McpRuntime,
    auth: AuthIdentity,
    agent_id: uuid.UUID,
    run_id: uuid.UUID,
    contained_agent_id: str | None = None,
) -> Asking | None:
    """The workflow step the credential is for, while it runs."""
    sm, settings, tenant_id = runtime.session_factory, runtime.settings, auth.tenant_id
    if auth.action_step:
        step = await running_action_limits(
            sm, settings, tenant_id=tenant_id, run_id=run_id, step_id=auth.execution_id
        )
    else:
        step = await running_step_limits(
            sm, settings, tenant_id=tenant_id, run_id=run_id, execution_id=auth.execution_id
        )
    if step is None:
        return None
    if contained_agent_id is None:
        agent = await find_executing_agent(runtime, auth, agent_id)
        if agent is None:
            return None
        contained_agent_id = agent.id
    held = None if auth.hold is None else auth.hold.channel_id
    async with runtime.session_factory() as session:
        return Asking(
            await turn_of_run(
                session,
                step.work,
                contained_agent_id,
                held=held,
            ),
            None,
            step,
        )


async def live_asker(runtime: McpRuntime, auth: AuthIdentity) -> Asking | None:
    """The agent's own turn; None for a caller that is no agent at work, such as an agent key
    held by a person or an operator."""
    if auth.chat_agent_id is None or auth.agent_id is not None or auth.is_operator:
        return None
    contained_agent_id = None
    if auth.contained_claim is not None:
        grant = auth.contained_grant
        if (
            grant is None
            or grant.binding is None
            or grant.binding.tenant_id != auth.tenant_id
            or grant.binding.account_id != auth.account_id
            or derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=grant.agent_id)
            != auth.chat_agent_id
        ):
            return None
        contained_agent_id = grant.agent_id
    if auth.workflow_run_id is not None:
        return await _step(
            runtime, auth, auth.chat_agent_id, auth.workflow_run_id, contained_agent_id
        )
    async with runtime.session_factory() as session:
        place, origin = await placed_turn(runtime, auth, session=session)
        if contained_agent_id is not None and (
            not place.known
            or (origin is not None and origin.responder_ma_agent_id != contained_agent_id)
        ):
            return None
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
    elif contained_agent_id is not None:
        agent_id = contained_agent_id
    elif (agent := await find_executing_agent(runtime, auth, auth.chat_agent_id)) is not None:
        agent_id = agent.id
    else:
        return None
    async with runtime.session_factory() as session:
        turn = await owner_turn(session, place if chat is None else chat, agent_id)
        fire = await _hosted_dm_fire(runtime, auth, session)
        if fire is not None:
            turn = replace(turn, dm_fire=fire is not False)
    return Asking(turn, None if chat is None else origin, fire=fire or None)


def reader_of(deps: CallDeps, asking: Asking | None) -> ByAgent | None:
    """Who a server that answers per person is told is reading, where an agent shows what it
    lists: the agent where it was asked, as a room reads the answer. None for no agent's turn."""
    if asking is None:
        return None
    policy = deps.settings.tool_safety
    return ByAgent(asking.turn, inner_verdict(deps.upstream.sessions, policy, asking.turn))


def caller_of(
    deps: CallDeps,
    policy: ToolSafetyPolicy,
    asking: Asking,
    *,
    said: Callable[[ToolVerdict], None] | None = None,
) -> ByAgent:
    """Who uses a connection in the agent's running turn, under the rules of its step, if it runs
    one: the same for a list and for the call. `said` is `inner_verdict`'s; a contained step has a
    verdict of its own (`step_verdict`), which ends the call where a rule cannot be read."""
    step = asking.step
    if step is not None and asking.turn.step == "closed":
        mine = step_verdict(deps.upstream.sessions, step.policy, asking.turn, step.approved)
        return ByAgent(asking.turn, mine)
    verdict = inner_verdict(
        deps.upstream.sessions, policy if step is None else step.policy, asking.turn, said=said
    )
    if step is not None and step.approved:
        verdict = _said_yes(verdict, step.approved)
    return ByAgent(asking.turn, verdict, private=asking.turn.place.private_job)


def _said_yes(verdict: Verdict, approved: frozenset[str]) -> Verdict:
    """A workflow step's approved tools run with no other yes, unless a rule turns them off."""

    async def said(reach: Reach, tool: Offered, arguments: Mapping[str, JsonValue]) -> Rule:
        rule = await verdict(reach, tool, arguments)
        yes = rule != "deny" and f"{reach.handle}/{tool.name}" in approved
        return "alone" if yes else rule

    return said


__all__ = ["Asking", "caller_of", "live_asker", "reader_of"]
