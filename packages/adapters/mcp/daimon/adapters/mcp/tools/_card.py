"""The person's Approve, for tools that undo or change something and run only on a card.

The tool is listed in `CARDED_TOOLS`, so the session holds it on `always_ask`: MA runs the
call once the person approves it. This refuses every call that cannot show that card: an agent
key, an operator token, a routine, a held or client credential or a turn with no card.
`provider_move_applies` is the one rule for the tools that move conversations to another
provider.
"""

from __future__ import annotations

from datetime import datetime

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import card_satisfied
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import get_verified_origin
from daimon.adapters.mcp.tools._conversation_calls import get_conversation_calls
from daimon.adapters.mcp.tools._session_gate import CARD_UNVERIFIED, session_card_gap
from daimon.core.host_calls import ASKED_AT
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.host_call_cards import get_card
from daimon.core.tool_safety import CARDED_TOOLS, ProviderMoveTool
from fastmcp.exceptions import ToolError

CHANGED_SINCE = "This changed after the card was shown, so nothing was done. Ask again."
NEEDS_CARD = "Confirm this in your chat conversation. Nothing changed."
CARDS_OFF = (
    "This needs the person to press Approve on a confirmation card, and approval cards are "
    "turned off here (tool safety is disabled); whoever runs this Daimon install can turn them "
    "on. Nothing changed. Do not retry."
)


async def require_card(
    runtime: McpRuntime, auth: AuthIdentity, *, tool_name: str, origin_context_id: str | None
) -> None:
    """Return only when a person confirmed this very call on a card; else refuse it."""
    origin = await get_verified_origin(runtime, auth, origin_context_id)
    await require_card_in(runtime, auth, origin, tool_name=tool_name)


async def require_card_in(
    runtime: McpRuntime,
    auth: AuthIdentity,
    origin: TurnOriginRow | None,
    *,
    tool_name: str,
    held: bool = False,
) -> None:
    """`require_card` in the turn `origin` records, for a caller that found it itself. `held`
    lets in a member's turn held to its channel, for a call that acts on that channel alone."""
    if (
        auth.agent_id is not None
        or auth.fire_bound
        or auth.is_external_agent
        or (auth.hold is not None and not held)
        or auth.client
        or (auth.no_confirmation_surface and not card_satisfied(auth))
        or auth.platform_user_id is None
    ):
        raise ToolError(NEEDS_CARD)
    if tool_name not in CARDED_TOOLS and not runtime.settings.tool_safety.enabled:
        # Only the always-carded tools still get a card with the policy off.
        raise ToolError(CARDS_OFF)
    if origin is None or not origin.attended:
        raise ToolError(NEEDS_CARD)
    if await session_card_gap(runtime, auth, origin, tool_name=tool_name) is not None:
        raise ToolError(NEEDS_CARD)


async def require_older_than_card(
    runtime: McpRuntime,
    auth: AuthIdentity,
    origin: TurnOriginRow | None,
    *,
    tool_name: str,
    made: datetime,
) -> None:
    """Refuse a call its person approved (`require_card_in`) where `made`, when what it acts on
    was recorded, is after the call: a card names a thing, and another may have its name since."""
    assert origin is not None, "an approved call has its turn"
    if not card_satisfied(auth) and made <= origin.created_at:
        return  # The card came later, in this same turn.
    asked = await _asked_at(runtime, auth, origin, tool_name)
    if asked is None or made > asked:
        raise ToolError(CHANGED_SINCE)


async def _asked_at(
    runtime: McpRuntime, auth: AuthIdentity, origin: TurnOriginRow, tool_name: str
) -> datetime | None:
    """When the agent made the approved call that runs now. Where a session has more than one,
    the first of them: none can use a later one's card."""
    if card_satisfied(auth) and auth.confirmed_call_id is not None:
        async with runtime.session_factory() as session:
            card = await get_card(session, tenant_id=auth.tenant_id, card_id=auth.confirmed_call_id)
        at = None if card is None else card.reference.get(ASKED_AT)
        return None if at is None else datetime.fromisoformat(at)
    record = await get_conversation_calls(runtime, auth, origin)
    return min(
        (c.at for c in record.calls if c.tool == tool_name and c.approved and not c.done and c.at),
        default=None,
    )


async def provider_move_applies(
    runtime: McpRuntime,
    auth: AuthIdentity,
    origin: TurnOriginRow,
    *,
    tool_name: ProviderMoveTool,
    moves: bool,
    confirming: bool,
) -> bool:
    """Whether a pick applies now, or first previews (False): one rule for `PROVIDER_MOVE_TOOLS`.

    A move to another provider sends it the conversations and their connector data,
    so it previews, then its confirming call runs on the person's card; a session
    that can't show one is refused. A model change within the provider applies.
    """
    if not moves:
        return True
    if not confirming:
        return False
    if await session_card_gap(runtime, auth, origin, tool_name=tool_name) is not None:
        raise ToolError(CARD_UNVERIFIED)
    return True


def provider_move_line(what: str, phrase: str, *, sends: str, field: str) -> str:
    """The preview's words: nothing changed, who receives what, and how to confirm."""
    return (
        f"Nothing changed yet. Moving {what} to {phrase} sends {sends}, and the connector "
        f"data they use, to that provider. Call again with the same arguments and this "
        f"{field}; the person confirms on the card."
    )
