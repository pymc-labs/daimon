"""Whether this call is the one press-approved call its credential names.

Set by the host call gate (`middleware.host_call_gate`) only after it consumed the
approved record, so a tool's own card check accepts the press as its card.
"""

from __future__ import annotations

import uuid
from contextvars import ContextVar
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from daimon.adapters.mcp.auth.resolver import AuthIdentity
    from daimon.core.stores.domain import TurnOriginRow

host_confirmed_call: ContextVar[uuid.UUID | None] = ContextVar("host_confirmed_call", default=None)


def card_satisfied(auth: AuthIdentity) -> bool:
    """True inside the one approved call; every card check asks this, never the claim alone."""
    confirmed = auth.confirmed_call_id
    return confirmed is not None and host_confirmed_call.get() == confirmed


#: The tools that run only for a `persons_own_call`. The gate cards none of them in a turn no
#: person's message started: the press would make that turn's call the person's.
PERSON_CALL_TOOLS: Final = frozenset(
    {
        "artifact_publish",
        "artifact_source",
        "artifact_delete",
        "artifact_transfer",
        "share_secret_with",
        "repo_memory_list",
        "repo_memory_view",
        "repo_memory_save",
        "repo_memory_delete",
    }
)


def persons_own_call(auth: AuthIdentity, origin: TurnOriginRow) -> bool:
    """Whether a person makes this call themselves: their own message started the turn, or
    they pressed Approve on the card for exactly this call. The turn a press wakes is not
    their message (`turn.invocation`), so only the consumed card speaks for them there."""
    return origin.human_invocation is True or card_satisfied(auth)
