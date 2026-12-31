"""GitHub request cards delivered where the person asked."""

from __future__ import annotations

import uuid
from dataclasses import replace
from typing import cast

import discord
from aiohttp import ClientError
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.discord._card import card_edit, card_rows, card_view
from daimon.adapters.mcp.tools.discord._card_place import CardPlace, card_place
from daimon.adapters.mcp.tools.discord._client import rest_client
from daimon.adapters.mcp.tools.slack._client import slack_web_client
from daimon.core.access_policy import DM_SCOPE_PREFIX, real_channel_id, real_thread_id
from daimon.core.authz import Place
from daimon.core.github_person_decisions import settled_card_text
from daimon.core.github_request_cards import (
    RequestCard,
    dm_card_parts,
    slack_dm_card_text,
    slack_mrkdwn_escape,
)
from daimon.core.outbound.mentions import untag
from daimon.core.outbound.opt_out import opt_out_names, tag_opt_outs
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    get_delivery,
    lock_delivery_slot,
    lock_shared_card_slot,
    lookup_request,
    record_delivery,
    record_reposted_requester_card,
    record_shared_card,
    shared_card_mention_allowed,
)
from fastmcp.exceptions import ToolError
from slack_sdk.errors import SlackApiError
from slack_sdk.web.async_client import AsyncWebClient

_DECISIONS = {
    "Add repo": "approve",
    "Allow": "approve",
    "Connect and add": "connect",
    "Decline": "decline",
    "Hide for me": "hide",
    "Cancel request": "cancel",
}
_LINK_LABELS = frozenset(
    {"Link GitHub", "Use another GitHub account", "Try again", "Get a new link"}
)


def _card_parts(text: str) -> tuple[str, str]:
    title, _, detail = text.partition("\n")
    return title, detail


async def slack_workspace_name(client: AsyncWebClient) -> str | None:
    """The workspace's name, or None when Slack does not give it: never its id."""
    try:
        identity = await client.auth_test()  # pyright: ignore[reportUnknownMemberType]
        name = cast(object, identity.get("team"))  # pyright: ignore[reportUnknownMemberType]
    # The SDK raises the last two for a 200 that is not a JSON object.
    except (SlackApiError, ClientError, TimeoutError, AttributeError, ValueError):
        return None
    return name if isinstance(name, str) and name else None


async def _slack_dm_request_card(
    client: AsyncWebClient, card: RequestCard, repo_names: list[str]
) -> RequestCard:
    server = await slack_workspace_name(client)
    names = [] if card.names_repos else repo_names
    return replace(card, text=slack_dm_card_text(card.text, server=server, repo_names=names))


def _discord_card(
    card: RequestCard,
    *,
    request_id: uuid.UUID,
    link_url: str | None,
    dm_parts: tuple[str, str] | None = None,
) -> discord.ui.LayoutView:
    """The request as a card with its buttons inside; the bot answers their persistent ids.

    `dm_parts` are its title and body in the asker's own direct message."""
    buttons: list[discord.ui.Item[discord.ui.LayoutView]] = []
    for label in ((card.primary,) if card.primary else ()) + card.secondary:
        if label in _LINK_LABELS and link_url:
            buttons.append(
                discord.ui.Button(
                    label=label,
                    style=discord.ButtonStyle.primary,
                    custom_id=f"github_request:{request_id}:link",
                )
            )
        elif label in _DECISIONS:
            buttons.append(
                discord.ui.Button(
                    label=label,
                    custom_id=f"github_request:{request_id}:{_DECISIONS[label]}",
                    style=(
                        discord.ButtonStyle.primary
                        if label == card.primary
                        else discord.ButtonStyle.secondary
                    ),
                )
            )
    # A thread message is public to its readers. The renderer marks cards
    # that name repositories before delivery.
    if dm_parts is not None:
        title, detail = (discord.utils.escape_markdown(part) for part in dm_parts)
    elif card.names_repos:
        title, detail = "GitHub request", "Only the requester can use this card."
    else:
        title, detail = _card_parts(card.text)
    return card_view(detail or None, title=title, controls=card_rows(buttons))


def person_denial_card() -> RequestCard:
    """The known denial, with no repository name or saved request."""
    return RequestCard(
        settled_card_text("refused"),
        "Use another GitHub account",
        (),
    )


def _discord_person_denial_card(
    *, account_id: uuid.UUID, dm_parts: tuple[str, str] | None = None
) -> discord.ui.LayoutView:
    card = person_denial_card()
    button: discord.ui.Button[discord.ui.LayoutView] = discord.ui.Button(
        label=card.primary,
        style=discord.ButtonStyle.primary,
        custom_id=f"github_person_link:{account_id}",
    )
    if dm_parts is not None:
        title, detail = (discord.utils.escape_markdown(part) for part in dm_parts)
        return card_view(detail or None, title=title, controls=card_rows([button]))
    return card_view(title=card.text, controls=card_rows([button]))


async def deliver_personal_denial_card(
    runtime: McpRuntime,
    *,
    platform: str,
    workspace_id: str,
    parent_channel_id: str,
    thread_id: str,
    platform_user_id: str,
    account_id: uuid.UUID,
    link_url: str | None,
    repo_name: str | None = None,
    poster: tuple[AuthIdentity, Place] | None = None,
    replace_request_id: uuid.UUID | None = None,
) -> bool:
    """Deliver a private denial without creating an access request."""
    card = person_denial_card()
    try:
        if platform == "discord":
            if runtime.settings.discord is None:
                return False
            token = runtime.settings.discord.bot_token.get_secret_value()

            async def post_or_edit(posted: str | None) -> bool:
                async with rest_client(token) as client:
                    if thread_id.startswith(DM_SCOPE_PREFIX):
                        if poster is None or repo_name is None:
                            return False
                        auth, origin = poster
                        channel_id = real_channel_id(thread_id, parent_channel_id)
                        place = await card_place(
                            client, runtime, auth, channel_id=channel_id, origin=origin
                        )
                        if not place.own_dm:
                            return False
                        view = _discord_person_denial_card(
                            account_id=account_id,
                            dm_parts=dm_card_parts(
                                card.text, server=place.dm_server, repo_names=[repo_name]
                            ),
                        )
                        if posted is not None:
                            await (
                                client.get_partial_messageable(int(channel_id))
                                .get_partial_message(int(posted))
                                .edit(
                                    **card_edit(view),
                                    allowed_mentions=discord.AllowedMentions.none(),
                                )
                            )
                        else:
                            await place.send(
                                view=view, allowed_mentions=discord.AllowedMentions.none()
                            )
                    else:
                        channel = await client.fetch_channel(int(thread_id))
                        if not isinstance(channel, discord.Thread):
                            return False
                        await channel.send(
                            view=_discord_person_denial_card(account_id=account_id),
                            allowed_mentions=discord.AllowedMentions.none(),
                        )
                    return True

            if replace_request_id is not None and thread_id.startswith(DM_SCOPE_PREFIX):
                if poster is None:
                    return False
                async with runtime.session_factory.begin() as session:
                    await lock_delivery_slot(
                        session,
                        request_id=replace_request_id,
                        recipient_account_id=account_id,
                    )
                    delivery = await get_delivery(
                        session,
                        tenant_id=poster[0].tenant_id,
                        request_id=replace_request_id,
                        recipient_account_id=account_id,
                    )
                    return await post_or_edit(None if delivery is None else delivery.message_id)
            return await post_or_edit(None)
        if platform == "slack":
            client = await slack_web_client(runtime, team_id=workspace_id)
            if thread_id.startswith(DM_SCOPE_PREFIX) and repo_name is not None:
                card = await _slack_dm_request_card(client, card, [repo_name])
            await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]
                channel=parent_channel_id,
                thread_ts=real_thread_id(thread_id),
                user=platform_user_id,
                text=card.text,
                blocks=_slack_blocks(card, request_id=uuid.UUID(int=0), link_url=link_url),
            )
            return True
    except (
        discord.HTTPException,
        SlackApiError,
        ClientError,
        TimeoutError,
        ToolError,
        ValueError,
    ):
        return False
    return False


async def deliver_shared_admin_card(
    runtime: McpRuntime,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    platform: str,
    workspace_id: str,
    admin_user_ids: list[str],
) -> bool:
    """Post one repo-free card, with at most three admin mention posts per thread per hour.

    Never in a direct message, which no admin reads."""
    async with runtime.session_factory.begin() as session:
        request = await lookup_request(session, request_id=request_id)
        if (
            request is None
            or request.tenant_id != tenant_id
            or request.thread_id.startswith(DM_SCOPE_PREFIX)
        ):
            return False
        await lock_shared_card_slot(session, request=request)
        request = await lookup_request(session, request_id=request_id)
        if request is None or request.status not in ("open", "waiting_github"):
            return False
        mention = (
            request.admin_card_message_id is None
            and bool(admin_user_ids)
            and await shared_card_mention_allowed(session, request=request)
        )
        title = f"{request.agent_name} needs GitHub access to continue."
        # Admins who asked never to be tagged are named, not pinged.
        skip = (
            await tag_opt_outs(
                runtime.session_factory,
                tenant_id=tenant_id,
                platform=platform,
                user_ids=admin_user_ids,
            )
            if mention
            else frozenset[str]()
        )
        names = await opt_out_names(
            runtime.session_factory, tenant_id=tenant_id, platform=platform, user_ids=skip
        )
        try:
            if platform == "discord":
                if runtime.settings.discord is None:
                    return False
                ids = [int(user_id) for user_id in admin_user_ids if user_id not in skip]
                mentions = (
                    untag(
                        " ".join(f"<@{user_id}>" for user_id in admin_user_ids),
                        "discord",
                        skip,
                        names,
                    )
                    if mention
                    else None
                )
                # The admins' mentions ride in the card's text; allowed_mentions decides the ping.
                view = card_view(
                    mentions,
                    title=title,
                    controls=card_rows(
                        [
                            discord.ui.Button(
                                label="Review", custom_id=f"github_request:{request_id}:review"
                            )
                        ]
                    ),
                )
                async with rest_client(
                    runtime.settings.discord.bot_token.get_secret_value()
                ) as client:
                    channel = await client.fetch_channel(
                        int(real_channel_id(request.thread_id, request.parent_channel_id))
                    )
                    if not isinstance(channel, discord.Thread):
                        return False
                    if request.admin_card_message_id:
                        message = channel.get_partial_message(int(request.admin_card_message_id))
                        await message.edit(
                            **card_edit(view), allowed_mentions=discord.AllowedMentions.none()
                        )
                        message_id = request.admin_card_message_id
                    else:
                        sent = await channel.send(
                            view=view,
                            allowed_mentions=discord.AllowedMentions(
                                users=[discord.Object(id=i) for i in ids],
                                everyone=False,
                                roles=False,
                                replied_user=False,
                            ),
                        )
                        message_id = str(sent.id)
            elif platform == "slack":
                client = await slack_web_client(runtime, team_id=workspace_id)
                mentions = (
                    untag(
                        " ".join(f"<@{user_id}>" for user_id in admin_user_ids),
                        "slack",
                        skip,
                        names,
                    )
                    if mention
                    else ""
                )
                text = f"{slack_mrkdwn_escape(title)} {mentions}".strip()
                blocks = [
                    {"type": "section", "text": {"type": "mrkdwn", "text": text}},
                    {
                        "type": "actions",
                        "elements": [
                            {
                                "type": "button",
                                "action_id": "github_request__review",
                                "value": str(request_id),
                                "text": {"type": "plain_text", "text": "Review"},
                            }
                        ],
                    },
                ]
                if request.admin_card_message_id:
                    await client.chat_update(  # pyright: ignore[reportUnknownMemberType]
                        channel=request.parent_channel_id,
                        ts=request.admin_card_message_id,
                        text=text,
                        blocks=blocks,
                    )
                    message_id = request.admin_card_message_id
                else:
                    sent = await client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                        channel=request.parent_channel_id,
                        thread_ts=real_thread_id(request.thread_id),
                        text=text,
                        blocks=blocks,
                    )
                    raw_message_id: object = sent.get("ts")
                    if not isinstance(raw_message_id, str):
                        return False
                    message_id = raw_message_id
            else:
                return False
        except (
            discord.HTTPException,
            SlackApiError,
            ClientError,
            TimeoutError,
            ValueError,
            KeyError,
        ):
            return False
        await record_shared_card(session, request=request, message_id=message_id, mentioned=mention)
        return True


def _slack_blocks(
    card: RequestCard, *, request_id: uuid.UUID, link_url: str | None
) -> list[dict[str, object]]:
    buttons: list[dict[str, object]] = []
    for label in ((card.primary,) if card.primary else ()) + card.secondary:
        if label in _LINK_LABELS and link_url:
            buttons.append(
                {
                    "type": "button",
                    "action_id": "github_request__link",
                    "url": link_url,
                    "text": {"type": "plain_text", "text": label},
                }
            )
        elif label in _DECISIONS:
            buttons.append(
                {
                    "type": "button",
                    "action_id": "github_request__decision",
                    "value": f"{request_id}:{_DECISIONS[label]}",
                    "text": {"type": "plain_text", "text": label},
                }
            )
    title, detail = _card_parts(card.text)
    blocks: list[dict[str, object]] = [
        {"type": "section", "text": {"type": "mrkdwn", "text": f"*{slack_mrkdwn_escape(title)}*"}}
    ]
    if detail:
        blocks.append(
            {"type": "section", "fields": [{"type": "mrkdwn", "text": slack_mrkdwn_escape(detail)}]}
        )
    if buttons:
        blocks.append({"type": "divider"})
        blocks.append({"type": "actions", "elements": buttons})
    return blocks


async def _discord_place(
    client: discord.Client,
    runtime: McpRuntime,
    request: AccessRequest,
    workspace_id: str,
    *,
    posted: str | None,
    poster: tuple[AuthIdentity, Place] | None,
) -> CardPlace | None:
    """Where the asker's card is or may go: the thread, or their own direct message."""
    channel_id = real_channel_id(request.thread_id, request.parent_channel_id)
    if not request.thread_id.startswith(DM_SCOPE_PREFIX):
        channel = await client.fetch_channel(int(channel_id))
        return CardPlace(channel) if isinstance(channel, discord.Thread) else None
    if posted is not None:
        server = (await client.fetch_guild(int(workspace_id))).name
        return CardPlace(client.get_partial_messageable(int(channel_id)), server)
    if poster is None:
        return None
    auth, origin = poster
    place = await card_place(client, runtime, auth, channel_id=channel_id, origin=origin)
    return place if place.own_dm else None


async def deliver_private_request_card(
    runtime: McpRuntime,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    workspace_id: str,
    request_id: uuid.UUID,
    recipient_account_id: uuid.UUID,
    platform_user_id: str,
    card: RequestCard,
    link_url: str | None = None,
    poster: tuple[AuthIdentity, Place] | None = None,
) -> bool:
    """Post in the originating thread or ephemerally to this recipient.

    `poster` is the turn that posts: a Discord direct message takes a new card only from its own
    requester's turn (`card_place`). A card already there is changed in place without it."""
    async with runtime.session_factory.begin() as session:
        await lock_delivery_slot(
            session, request_id=request_id, recipient_account_id=recipient_account_id
        )
        delivery = await get_delivery(
            session,
            tenant_id=tenant_id,
            request_id=request_id,
            recipient_account_id=recipient_account_id,
        )
        request = await lookup_request(session, request_id=request_id)
        if request is None or request.tenant_id != tenant_id:
            return False
        if delivery is not None and delivery.dismissed_at is not None:
            return False
        try:
            if platform == "discord":
                if runtime.settings.discord is None:
                    return False
                token = runtime.settings.discord.bot_token.get_secret_value()
                posted = None if delivery is None else delivery.message_id
                async with rest_client(token) as client:
                    place = await _discord_place(
                        client, runtime, request, workspace_id, posted=posted, poster=poster
                    )
                    if place is None:
                        return False
                    view = _discord_card(
                        card,
                        request_id=request_id,
                        link_url=link_url,
                        dm_parts=dm_card_parts(
                            card.text,
                            server=place.dm_server,
                            repo_names=[] if card.names_repos else request.repo_names,
                        )
                        if place.own_dm
                        else None,
                    )
                    if posted is not None:
                        channel = place.channel
                        assert isinstance(channel, discord.Thread | discord.PartialMessageable)
                        await channel.get_partial_message(int(posted)).edit(
                            **card_edit(view), allowed_mentions=discord.AllowedMentions.none()
                        )
                        return True
                    message = await place.send(
                        view=view, allowed_mentions=discord.AllowedMentions.none()
                    )
                    message_id = str(message.id)
            elif platform == "slack":
                client = await slack_web_client(runtime, team_id=workspace_id)
                if request.thread_id.startswith(DM_SCOPE_PREFIX):
                    card = await _slack_dm_request_card(client, card, request.repo_names)
                blocks = _slack_blocks(card, request_id=request_id, link_url=link_url)
                sent = await client.chat_postEphemeral(  # pyright: ignore[reportUnknownMemberType]
                    channel=request.parent_channel_id,
                    thread_ts=real_thread_id(request.thread_id),
                    user=platform_user_id,
                    text=card.text,
                    blocks=blocks,
                )
                message_id = str(sent.get("message_ts") or sent.get("ts") or uuid.uuid4())
            else:
                return False
        except (
            discord.HTTPException,
            SlackApiError,
            ClientError,
            TimeoutError,
            ToolError,
            ValueError,
        ):
            return False
        if not message_id:
            return False
        recorded = await record_delivery(
            session,
            tenant_id=tenant_id,
            request_id=request_id,
            recipient_account_id=recipient_account_id,
            platform_user_id=platform_user_id,
            message_id=message_id,
        )
        if not recorded and platform == "slack":
            return await record_reposted_requester_card(
                session,
                tenant_id=tenant_id,
                request_id=request_id,
                recipient_account_id=recipient_account_id,
                message_id=message_id,
            )
        return recorded
