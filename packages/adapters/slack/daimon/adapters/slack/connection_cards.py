"""Connection cards on Slack: the press, the private key form, the admin's request cards, and the
round that sends them.

The core holds every rule (`daimon.core.connections.connect` and `chat_cards`). Here a press opens
the key form or is passed on, and what comes back is drawn: the card again, a sign-in link for
the presser alone, or a word to them. A key or a link is never logged, echoed or put in an error.
Slack's three seconds are met by the click's own ack, which comes before anything here runs; the
key form opens first of all.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import structlog
from daimon.adapters.slack.admin import resolve_admin_status
from daimon.adapters.slack.credential_forms import build_credential_modal
from daimon.adapters.slack.credential_submissions import post_ephemeral
from daimon.adapters.slack.interactions import resolve_web_client
from daimon.adapters.slack.posted_controls import edit_posted_card
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.adapters.slack.workflow_cards import client_of
from daimon.core.access_policy import DM_SCOPE_PREFIX
from daimon.core.connections import chat_cards, connect
from daimon.core.connections.model import Actor, Person, Refused
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.mcp_oauth import INVITE_BUTTON_LABEL
from daimon.core.posted_controls import NO_LONGER_VALID_MESSAGE, PostedCard
from daimon.core.posted_controls.slack_blocks import build_card_blocks, card_notification_text
from daimon.core.stores import connection_requests as queue
from daimon.core.stores.credential_requests import peek_credential_request
from daimon.core.stores.domain import CredentialRequestRow
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.web_links import WebAt
from daimon.core.workflows.views import obj, seq
from slack_sdk.errors import SlackApiError
from slack_sdk.web.async_client import AsyncWebClient

log = structlog.get_logger(__name__)

#: A card button of an admin's request card routes by its own id, `cnr:<request>:<action>`.
REQUEST_CARD_PREFIX = "cnr:"

_UNAVAILABLE = "Connections are not set up on this Daimon yet. Ask whoever runs this Daimon."
_FAILED = "Something went wrong. Nothing was saved. Try again."
_LINK_FOR = "Sign in to {server}. This link is yours alone and works for ten minutes."


def is_request_card_action(action_id: str) -> bool:
    return action_id.startswith(REQUEST_CARD_PREFIX)


def _thread_of(row: CredentialRequestRow) -> str | None:
    """The thread a card sits in, which a /dm-me conversation's private scope is not."""
    thread = row.origin_thread_id
    return None if thread is None or thread.startswith(DM_SCOPE_PREFIX) else thread


def _located(row: CredentialRequestRow, channel_id: str, message_ts: str) -> bool:
    """Whether a press came from the card's own conversation."""
    return (row.parent_channel_id in (None, channel_id)) and (
        row.posted_message_id in (None, message_ts)
    )


async def _presser(
    runtime: SlackRuntime, client: AsyncWebClient, *, tenant_id: uuid.UUID, team_id: str, user: str
) -> Actor:
    """Who presses, in the workspace of the card, with their admin standing read now."""
    async with runtime.sessionmaker.begin() as session:
        principal = await get_or_create_platform_principal(
            session, tenant_id=tenant_id, platform="slack", external_id=user
        )
    admin = bool(await resolve_admin_status(client, user_id=user, host_team_id=team_id))
    person = Person(tenant_id, principal.account_id, "slack", user, team_id)
    return Actor(person, admin and principal.foreign_home_id is None)


def _link_blocks(text: str, link: str) -> dict[str, Any]:
    return {
        "text": text,
        "blocks": [
            {"type": "section", "text": {"type": "mrkdwn", "text": text}},
            {
                "type": "actions",
                "elements": [
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": INVITE_BUTTON_LABEL},
                        "url": link,
                        "action_id": "mcp_oauth_open",
                    }
                ],
            },
        ],
    }


async def answer(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    row: CredentialRequestRow,
    *,
    team_id: str,
    user_id: str,
    channel_id: str,
    message_ts: str,
    key: str | None = None,
) -> None:
    """Press a connection's card as `user_id`, and show the presser the answer. The click was
    acknowledged before this runs, as the press may contact the server."""
    thread = _thread_of(row)

    async def say(text: str, *, error: bool = False) -> None:
        await post_ephemeral(
            client, channel_id=channel_id, user_id=user_id, text=text, thread_ts=thread, error=error
        )

    if not _located(row, channel_id, message_ts):
        await say(NO_LONGER_VALID_MESSAGE, error=True)
        return
    if (deps := runtime.connections) is None:
        await say(_UNAVAILABLE, error=True)
        return
    try:
        actor = await _presser(
            runtime, client, tenant_id=row.tenant_id, team_id=team_id, user=user_id
        )
        step = await connect.press(deps, actor, row.token, key=key, located=True)
    except Exception as err:
        # Boundary: class name only, as the exception may carry the submitted key.
        log.warning("connection_cards.press_failed", err_type=type(err).__name__)
        await say(_FAILED, error=True)
        return
    if step.row is not None:
        await edit_posted_card(client, row=step.row, state=step.state)
    if step.link is not None:
        await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]
            channel=channel_id,
            user=user_id,
            thread_ts=thread,
            **_link_blocks(_LINK_FOR.format(server=row.target), step.link),
        )
    elif step.text:
        await say(step.text, error=step.kind == "refused")


async def press_connection_card(
    runtime: SlackRuntime,
    client: AsyncWebClient,
    *,
    row: CredentialRequestRow,
    team_id: str,
    user_id: str,
    channel_id: str,
    message_ts: str,
    trigger_id: str,
) -> None:
    """The press on a connection's card, once its requester and expiry are checked: the key form
    where the card asks for one, else the press."""
    if connect.wants_key(row):
        await client.views_open(  # pyright: ignore[reportUnknownMemberType]
            trigger_id=trigger_id,
            view=build_credential_modal(
                kind="connect",
                token=row.token,
                channel_id=channel_id,
                message_ts=message_ts,
                target=row.target,
                agent_name=row.target_name or "the agent",
            ),
        )
        return
    await answer(
        runtime, client, row, team_id=team_id, user_id=user_id,
        channel_id=channel_id, message_ts=message_ts,
    )  # fmt: skip


async def run_connect_submission(
    runtime: SlackRuntime,
    *,
    team_id: str,
    user_id: str,
    channel_id: str,
    message_ts: str,
    token: str,
    value: str,
) -> None:
    """The key form's submit, after the ack closed it: the press again, with the key typed."""
    client = await resolve_web_client(runtime, team_id=team_id)
    if client is None:
        return
    async with runtime.sessionmaker() as session:
        row = await peek_credential_request(session, token=token)
    if row is None or row.tenant_id != derive_tenant_uuid(platform="slack", workspace_id=team_id):
        await post_ephemeral(
            client,
            channel_id=channel_id,
            user_id=user_id,
            text=NO_LONGER_VALID_MESSAGE,
            error=True,
        )
        return
    await answer(
        runtime, client, row, team_id=team_id, user_id=user_id,
        channel_id=channel_id, message_ts=message_ts, key=value,
    )  # fmt: skip


async def press_request_card(runtime: SlackRuntime, payload: dict[str, Any]) -> None:
    """A press on an admin's request card, answered on the card; a refusal is shown to the
    presser alone."""
    team_id = str(obj(payload.get("team")).get("id") or "")
    user_id = str(obj(payload.get("user")).get("id") or "")
    channel_id = str(obj(payload.get("channel")).get("id") or "")
    message_ts = str(obj(payload.get("container")).get("message_ts") or "")
    action = obj((seq(payload.get("actions")) or [{}])[0])
    custom_id = str(action.get("action_id") or "")
    client = await resolve_web_client(runtime, team_id=team_id) if team_id and user_id else None
    if client is None or not channel_id or not message_ts:
        return

    async def say(text: str) -> None:
        await post_ephemeral(client, channel_id=channel_id, user_id=user_id, text=text, error=True)

    try:
        parsed = chat_cards.parse_custom_id(custom_id)
        deps = runtime.connections
        if parsed is None or deps is None:
            await say(chat_cards.UNAVAILABLE)
            return
        async with runtime.sessionmaker() as session:
            tenant_id = await queue.tenant_of(session, parsed[0])
        if tenant_id is None or tenant_id != derive_tenant_uuid(
            platform="slack", workspace_id=team_id
        ):
            await say(chat_cards.UNAVAILABLE)
            return
        actor = await _presser(runtime, client, tenant_id=tenant_id, team_id=team_id, user=user_id)
        pressed = await chat_cards.press(deps.changes, runtime.settings, actor, custom_id)
    except Exception:
        # Boundary: a failed press must answer the presser, not leave the click hanging.
        log.exception("connection_card.press_failed", custom_id=custom_id)
        await say(chat_cards.UNAVAILABLE)
        return
    if isinstance(pressed, Refused):
        await say(pressed.text)
        return
    try:
        await client.chat_update(  # pyright: ignore[reportUnknownMemberType]
            channel=channel_id,
            ts=message_ts,
            text=card_notification_text(pressed),
            blocks=build_card_blocks(pressed),
        )
    except SlackApiError as err:
        log.warning(
            "connection_card.edit_failed",
            error=str(err.response.get("error", "slack_api_error")),  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType]
        )


def follower(
    runtime: SlackRuntime,
    *,
    send: chat_cards.CardSender,
    links: WebAt,
    workflow_round: Callable[[], Awaitable[int]],
) -> Callable[[], Awaitable[int]]:
    """One round of the workflow cards, then one of the connection requests."""

    async def under(form: CredentialRequestRow, card: PostedCard) -> object | None:
        if form.origin_thread_id is None or form.posted_message_id is None:
            return None
        if (client := await client_of(runtime, form.tenant_id)) is None:
            return None
        return await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
            channel=form.parent_channel_id or form.channel_id,
            thread_ts=_thread_of(form),
            text=card_notification_text(card),
            blocks=build_card_blocks(card),
        )

    async def once() -> int:
        moved = await workflow_round()
        if runtime.connections is None:
            return moved
        return moved + await chat_cards.follow_connection_requests(
            runtime.connections.changes,
            runtime.settings,
            platform="slack",
            send=send,
            under=under,
            links=links,
            now=datetime.now(UTC),
        )

    return once


__all__ = [
    "follower",
    "is_request_card_action",
    "press_connection_card",
    "press_request_card",
    "run_connect_submission",
]
