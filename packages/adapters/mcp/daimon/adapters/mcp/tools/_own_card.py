"""Post a card Daimon answers itself (a host call) into the turn's thread.

One poster for every platform, so the call gate and the connector relay reach the same places
with the same visibility and write checks as the credential card.
"""

from __future__ import annotations

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import turn_origin_place
from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX, DM_SCOPE_PREFIX
from daimon.core.evals.eval_tenant import is_eval_tenant
from daimon.core.posted_controls import PostedCard
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.web_notices import WebControlNotice
from fastmcp.exceptions import ToolError


def card_channel(origin: TurnOriginRow) -> str:
    """The Discord channel a card of this turn is posted in. A private conversation's and a
    channel timer's thread are queue scopes that name no channel: theirs is the parent."""
    scoped = origin.thread_id.startswith((DM_SCOPE_PREFIX, CHANNEL_SCOPE_PREFIX))
    return origin.parent_channel_id if scoped else origin.thread_id


async def post_own_card(
    runtime: McpRuntime, auth: AuthIdentity, *, origin: TurnOriginRow, card: PostedCard
) -> str:
    """Post `card` into the verified origin's thread; the posted message's id. An eval
    caller's card goes to its item's simulated chat, never a real one."""
    if is_eval_tenant(auth.tenant_id):
        return await notify_eval_card(runtime, auth, card)
    place = turn_origin_place(origin)
    if origin.platform == "slack":
        from daimon.adapters.mcp.tools.slack._credential_button import post_slack_control_card

        return await post_slack_control_card(
            runtime,
            auth,
            channel_id=origin.parent_channel_id,
            # A /dm-me scope is not a Slack ts: the card goes to the top of the DM.
            thread_ts=None if origin.thread_id.startswith(DM_SCOPE_PREFIX) else origin.thread_id,
            card=card,
            origin=place,
        )
    if origin.platform == "teams":
        from daimon.adapters.mcp.tools.teams._send import post_teams_control_card

        if runtime.teams_client is None:
            raise ToolError("Teams tools are not configured on this server")
        return await post_teams_control_card(
            runtime, auth, thread_id=origin.thread_id, card=card, origin=place
        )
    if origin.platform == "discord":
        from daimon.adapters.mcp.tools.discord._switch_card import post_switch_card

        return await post_switch_card(
            runtime,
            auth,
            channel_id=card_channel(origin),
            card=card,
            origin=place,
        )
    if origin.platform == "web":
        return await _notify_web(runtime, origin, card)
    raise ToolError("I can't post a confirmation card in this conversation. Nothing changed.")


def _card_id(card: PostedCard) -> str:
    """ "hcc:<id>": every button of the card shares it, and the press route checks it."""
    pressable = next((button.custom_id for button in card.buttons if button.custom_id), None)
    if pressable is None or pressable.count(":") != 2:
        raise ToolError("I can't post a confirmation card in this conversation. Nothing changed.")
    return pressable.rsplit(":", 1)[0]


async def notify_eval_card(runtime: McpRuntime, auth: AuthIdentity, card: PostedCard) -> str:
    """Name the host call's card to the eval worker running the caller's item."""
    from daimon.core.evals.chat.cards import EvalCardNotice, send_eval_card

    if auth.eval_item_id is None:
        raise ToolError("I can't post a confirmation card in this conversation. Nothing changed.")
    card_id = _card_id(card)
    async with runtime.session_factory.begin() as session:
        await send_eval_card(session, EvalCardNotice(item_id=auth.eval_item_id, card_id=card_id))
    return card_id


def web_control_notice(card: PostedCard, *, thread_id: str) -> WebControlNotice:
    """The card as the web process raises it in the person's chat."""
    return WebControlNotice(
        thread_id=thread_id,
        card_id=_card_id(card),
        title=card.headline,
        details=card.facts,
        footer=card.footer,
    )


async def _notify_web(runtime: McpRuntime, origin: TurnOriginRow, card: PostedCard) -> str:
    """Hand the card to the web process, which shows it in the person's chat."""
    from daimon.core.stores.web_notices import send_web_notice

    notice = web_control_notice(card, thread_id=origin.thread_id)
    async with runtime.session_factory.begin() as session:
        await send_web_notice(session, notice)
    return notice.card_id
