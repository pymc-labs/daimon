"""Which agent calls, in which turn, and who asks in it now.

Read afresh for every call from the credential Daimon signed and the turn record it wrote,
in one database session. The person is the turn's own asker: never the credential's account
alone (in a shared hosted thread that is the thread's), and never anyone a tool's input
names; nor is a shared hosted thread's asker one whose own sign-in is used. Nobody asks in a
routine, a watch, a timer, a page's question, a helper's turn, an agent chat or an eval, and
with two live turns in one session nobody can tell who does.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.capability_gate import find_executing_agent
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._call_place import placed_turn
from daimon.core.connections.agent_use import AgentTurn, routine_turn, turn_of
from daimon.core.stores.domain import TurnOriginRow


@dataclass(frozen=True, slots=True)
class Asking:
    """The agent's running turn. `turn.person` asks, None when nobody does; `origin` is the
    turn's record, None outside a chat turn."""

    turn: AgentTurn
    origin: TurnOriginRow | None


async def live_asker(runtime: McpRuntime, auth: AuthIdentity) -> Asking | None:
    """The agent's own turn; None for a caller that is no agent at work, such as an agent key
    held by a person or an operator."""
    if auth.chat_agent_id is None or auth.agent_id is not None or auth.is_operator:
        return None
    async with runtime.session_factory() as session:
        place, origin = await placed_turn(runtime, auth, session=session)
        alone = auth.fire_bound or auth.eval_item_id is not None
        if origin is not None and not alone:
            shared = auth.requester_account_id is not None
            now = datetime.now(UTC)
            return Asking(await turn_of(session, origin, place, now=now, shared=shared), origin)
    if origin is not None:
        return Asking(AgentTurn(place, origin.responder_ma_agent_id), None)
    agent = await find_executing_agent(runtime, auth, auth.chat_agent_id)
    if agent is None:
        return None
    async with runtime.session_factory() as session:
        return Asking(await routine_turn(session, place, agent.id), None)


__all__ = ["Asking", "live_asker"]
