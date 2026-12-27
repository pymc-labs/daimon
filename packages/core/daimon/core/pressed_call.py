"""Who a signed server is told asks for a write that a person approved on a card.

On Claude the session asks first, so an approved write runs in the turn that asked for it.
An OpenAI or Gemini turn can't wait: its card is pressed later, and the call runs in the
turn the press wakes, whose own record names no message. The card says who that call is
for: a signed server's card records the turn that asked, as `caller.verify` proved it then
(`asked_by`), and `pressed_turn` gives that turn back while the card still matches.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Final, cast, get_args

from daimon.core.caller import Attributed, Chat, FollowUp, FollowUpReason, SessionTurn
from daimon.core.host_calls import ROUTE_CONNECTOR
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.host_call_cards import get_card
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: The key of a card's `reference` that holds what `asked_by` returned.
ASKED: Final = "asked"


@dataclass(frozen=True)
class PressedCall:
    """The one call a pressed card's credential is about to make."""

    card_id: uuid.UUID
    agent_id: uuid.UUID
    #: The person's own id on the platform, as the credential names them.
    person: str | None
    server_key: str
    tool: str
    args_digest: str
    #: Whether this same request already took the card to run it (`host_call_cards.consume`).
    taken: bool = False


def asked_by(who: Attributed) -> dict[str, str | None] | None:
    """The proven turn that asks for a call, for its card, or None: no card may be posted,
    because nobody could be named when it is pressed."""
    match who.origin:
        case Chat():
            place = who.legacy.place
            if place is None or not place.message_id:
                return None
            return {"wake": "turn", "channel": place.channel_id, "msg": place.message_id}
        case FollowUp(_, reason):
            return {"wake": reason}
        case _:
            return None


async def pressed_turn(
    sessions: async_sessionmaker[AsyncSession],
    running: TurnOriginRow,
    call: PressedCall,
    *,
    now: datetime,
) -> SessionTurn | None:
    """The turn that asked for `call`, standing where the woken turn `running` stands.

    None unless the card is approved, not run out and not used, and names this workspace,
    person, agent, app, channel, thread, server, tool and arguments. The place is judged
    as it is now: only the message and the channel it is in come from the card.
    """
    async with sessions() as session:
        card = await get_card(session, tenant_id=running.tenant_id, card_id=call.card_id)
    if (
        card is None
        or running.helper_of is not None
        or card.status != ("executing" if call.taken else "approved")
        or card.expires_at <= now
        or (card.requester_account_id, card.requester_platform_user_id)
        != (running.account_id, call.person)
        or (card.executing_agent_id, card.executing_ma_agent_id)
        != (call.agent_id, running.responder_ma_agent_id)
        or (card.platform, card.channel_id, card.thread_id)
        != (running.platform, running.parent_channel_id, running.thread_id)
        or (card.tool_name, card.args_digest) != (call.tool, call.args_digest)
        or (card.reference.get("route"), card.reference.get("server_key"))
        != (ROUTE_CONNECTOR, call.server_key)
    ):
        return None
    raw = card.reference.get(ASKED)
    asked = cast("Mapping[str, object]", raw if isinstance(raw, dict) else {})
    wake, channel, message = asked.get("wake"), asked.get("channel"), asked.get("msg")
    if wake == "turn":
        if not (isinstance(message, str) and message) or not isinstance(channel, str | None):
            return None
        return SessionTurn(
            running.model_copy(
                update={
                    "human_invocation": True,
                    "platform_channel_id": channel,
                    "platform_message_id": message,
                }
            ),
            granted=True,
        )
    if wake in get_args(FollowUpReason):
        return SessionTurn(running, granted=True, asked_as=cast("FollowUpReason", wake))
    return None


__all__ = ["ASKED", "PressedCall", "asked_by", "pressed_turn"]
