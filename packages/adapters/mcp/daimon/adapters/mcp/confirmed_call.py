"""Whether this call is the one press-approved call its credential names.

Set by the host call gate (`middleware.host_call_gate`) only after it consumed the
approved record, so a tool's own card check accepts the press as its card.
"""

from __future__ import annotations

import uuid
from contextvars import ContextVar
from typing import TYPE_CHECKING

from daimon.core.turn.person_calls import (
    CONDITIONAL_PERSON_CALL_TOOLS,
    PERSON_CALL_TOOLS,
    SHARED_CREATE_TOOLS,
    needs_person_for_call,
)

__all__ = [
    "CONDITIONAL_PERSON_CALL_TOOLS",
    "PERSON_CALL_TOOLS",
    "SHARED_CREATE_TOOLS",
    "needs_person_for_call",
    "host_confirmed_call",
    "card_satisfied",
    "persons_own_call",
    "attended_owner_call",
]

if TYPE_CHECKING:
    from daimon.adapters.mcp.auth.resolver import AuthIdentity
    from daimon.core.stores.domain import TurnOriginRow

host_confirmed_call: ContextVar[uuid.UUID | None] = ContextVar("host_confirmed_call", default=None)


def card_satisfied(auth: AuthIdentity) -> bool:
    """True inside the one approved call; every card check asks this, never the claim alone."""
    confirmed = auth.confirmed_call_id
    return confirmed is not None and host_confirmed_call.get() == confirmed


def persons_own_call(auth: AuthIdentity, origin: TurnOriginRow) -> bool:
    """Whether a person makes this call themselves: their own message started the turn, or
    they pressed Approve on the card for exactly this call. The turn a press wakes is not
    their message (`turn.invocation`), so only the consumed card speaks for them there."""
    return origin.human_invocation is True or card_satisfied(auth)


def attended_owner_call(auth: AuthIdentity, origin: TurnOriginRow | None) -> bool:
    """One person's own attended chat call, where they can answer for the change.

    A job made in a shared room may still report only to its owner's private chat.
    """
    return (
        origin is not None
        and auth.platform_user_id is not None
        and auth.chat_agent_id is not None
        and not auth.is_external_agent
        and auth.eval_item_id is None
        and not auth.is_operator
        and not auth.action_step
        and not auth.fire_bound
        and not auth.client
        and auth.hold is None
        and auth.requester_account_id is None
        and origin.account_id == auth.account_id
        and origin.attended
        and origin.helper_of is None
        and not origin.sender_foreign
        and not origin.is_setup
        and persons_own_call(auth, origin)
    )
