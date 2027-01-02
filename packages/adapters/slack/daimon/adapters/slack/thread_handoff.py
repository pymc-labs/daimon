"""The Hand over button on a Slack thread whose channel now answers with another agent.

Slack's side of `daimon.adapters.discord.thread_handoff`: the responder-changed
notice carries a button whose value is the agent the channel answers with now.
A click hands the thread to that agent for the person who clicked, decided by
`daimon.core.thread_handoff` under the tenant policy lock with their live
live. The value is only a request; an external Slack Connect member's click is
dropped.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from daimon.adapters.slack.app import SlackApp

import structlog
from daimon.adapters.slack.admin_caller import admin_caller
from daimon.adapters.slack.blockkit import notice_fields, notice_update_fields
from daimon.adapters.slack.gating import is_external_interactive
from daimon.adapters.slack.interactions import resolve_web_client
from daimon.adapters.slack.repeats import only_while
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.adapters.slack.user_groups import user_group_lookup
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.thread_handoff import handover_seed, switch_thread_on_request
from slack_sdk.errors import SlackApiError

__all__ = ["HAND_OVER_ACTION_ID", "build_hand_over_blocks", "handle_hand_over_click"]

log = structlog.get_logger()

# Disjoint from every other action_id app.py routes.
HAND_OVER_ACTION_ID: Final = "thread_hand_over"


def build_hand_over_blocks(*, text: str, agent_id: str, agent_name: str) -> list[dict[str, Any]]:
    """Separate the thread state, supported action, and new-thread hint."""
    summary, _, hint = text.partition("\n")
    return [
        {"type": "section", "text": {"type": "mrkdwn", "text": summary}},
        {"type": "divider"},
        {
            "type": "actions",
            "elements": [
                {
                    "type": "button",
                    "action_id": HAND_OVER_ACTION_ID,
                    "text": {"type": "plain_text", "text": f"Switch to {agent_name}"[:75]},
                    "value": agent_id,
                    "style": "primary",
                }
            ],
        },
        {"type": "context", "elements": [{"type": "mrkdwn", "text": hint}]},
    ]


async def handle_hand_over_click(
    runtime: SlackRuntime,
    payload: dict[str, Any],
    *,
    app: SlackApp,
    still_ours: Callable[[], bool] = lambda: True,
) -> None:
    """Switch the clicked thread to the button's agent, or say privately why not.

    `still_ours` is asked after the waits, before the switch and before the notice or the
    button changes: a process that lost its messages does none of it.
    """
    clicked_at = datetime.now(UTC)
    if is_external_interactive(payload):
        log.info("thread_handoff.external_click_rejected")
        return
    team: dict[str, Any] = payload.get("team") or {}
    user: dict[str, Any] = payload.get("user") or {}
    channel: dict[str, Any] = payload.get("channel") or {}
    container: dict[str, Any] = payload.get("container") or {}
    message: dict[str, Any] = payload.get("message") or {}
    team_id = str(team.get("id") or "")
    user_id = str(user.get("id") or "")
    channel_id = str(channel.get("id") or container.get("channel_id") or "")
    notice_ts = str(container.get("message_ts") or message.get("ts") or "")
    thread_ts = str(message.get("thread_ts") or container.get("thread_ts") or "")
    actions: list[dict[str, Any]] = payload.get("actions") or []
    agent_id = str(actions[0].get("value") or "") if actions else ""
    if not (team_id and user_id and channel_id and thread_ts and agent_id):
        return
    client = await resolve_web_client(runtime, team_id=team_id)
    if client is None:
        return
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    seed: str | None = None
    try:
        cursor: str | None = None
        for _ in range(20):
            response = await client.conversations_replies(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk kwargs
                channel=channel_id,
                ts=thread_ts,
                latest=notice_ts or None,
                inclusive=False,
                limit=100,
                cursor=cursor,
            )
            messages: list[dict[str, Any]] = response.get("messages", [])
            latest = next(
                (
                    str(m.get("text") or "")
                    for m in reversed(messages)
                    if m.get("user") == user_id and not m.get("bot_id")
                ),
                None,
            )
            if latest is not None:
                seed = latest
            metadata: dict[str, Any] = response.get("response_metadata") or {}
            cursor = str(metadata.get("next_cursor") or "") or None
            if not cursor:
                break
        else:
            seed = None  # An incomplete read cannot identify the clicker's newest message.
    except SlackApiError:
        seed = None
        log.warning("thread_handoff.seed_unreadable", thread_id=thread_ts)
    caller = await admin_caller(client, user_id=user_id)
    if not still_ours():
        return
    outcome = await switch_thread_on_request(
        runtime.anthropic,
        runtime.sessionmaker,
        tenant_id=tenant_id,
        platform="slack",
        parent_channel_id=channel_id,
        thread_id=thread_ts,
        ma_agent_id=agent_id,
        caller=caller,
        default=runtime.deployment_default,
        channel=f"<#{channel_id}>",
        now=datetime.now(UTC),
        dm_groups=user_group_lookup(runtime, client, team_id=team_id, fresh=True),
    )
    log.info(
        "thread_handoff.clicked", platform="slack", switched=outcome.switched, agent_id=agent_id
    )
    if not still_ours():
        return
    if outcome.switched:
        click_ts = str(actions[0].get("action_ts") or f"{clicked_at.timestamp():.6f}")
        event = {
            "type": "app_mention",
            "user": user_id,
            "user_team": team_id,
            "channel": channel_id,
            "thread_ts": thread_ts,
            "ts": click_ts,
            "event_ts": click_ts,
            "text": handover_seed(seed, agent_name=outcome.destination_name or ""),
            "_handover_agent_id": agent_id,
            "_reaction_ts": notice_ts,
        }
        app._spawn(app._handle_app_mention(event, team_id=team_id))  # pyright: ignore[reportPrivateUsage]  # normal mention ingress outlives the click
    try:
        if not outcome.switched:
            with only_while(still_ours):
                await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
                    channel=channel_id,
                    user=user_id,
                    thread_ts=thread_ts,
                    **notice_fields(outcome.text),
                )
            return
        # The agent now answering is told (`switch_thread_on_request`); nothing is posted.
        if notice_ts:
            # The notice's button has done its job; keep its text, drop the card's button.
            attachments: list[dict[str, Any]] = message.get("attachments") or [{}]
            notice_text = str(attachments[0].get("fallback") or message.get("text") or "")
            with only_while(still_ours):
                await client.chat_update(  # pyright: ignore[reportUnknownMemberType]  # slack_sdk **kwargs: Unknown
                    channel=channel_id,
                    ts=notice_ts,
                    **notice_update_fields(notice_text, neutral=True),
                )
    except SlackApiError as err:
        log.warning(
            "thread_handoff.notice_failed",
            error=str(err.response.get("error", "slack_api_error")),  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]  # slack_sdk response is dict-like
        )
