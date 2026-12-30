"""A GitHub access request in its asker's own direct message: one card, changed in place.

`daimon.core.github_request_cards.dm_card_parts` holds what it always says: the server and the
repo. The agent's tool posts it; a press, the end of the wait and GitHub's confirmation change
that same card, and nothing else is posted.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any, Final

import aiohttp
import structlog
from daimon.adapters.discord.agent_setup.github_connect_card import connect_card
from daimon.adapters.discord.agent_setup.github_home import connect_button
from daimon.adapters.discord.agent_setup.github_requests import agent_refusal, connected_names
from daimon.adapters.discord.card import card_edit, card_rows, card_view
from daimon.adapters.discord.checks import PressRefused, card_presser
from daimon.adapters.discord.names import server_name
from daimon.adapters.discord.press import acknowledge, tell_presser
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.dm_access import private_chat_over
from daimon.core.github_connect_cards import resolve_connect_card
from daimon.core.github_panel import safe_github_error, sync_connect_admin
from daimon.core.github_person_decisions import settled_card_text
from daimon.core.github_request_cards import dm_card_parts, requester_card
from daimon.core.github_request_decisions import (
    ConnectOrigin,
    added_text,
    approve_connected,
    approve_with_connect,
)
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.github_access_requests import (
    PERSON_WAIT_ERROR,
    AccessRequest,
    cancel_request,
    get_delivery,
    is_person_wait,
    list_thread_requests,
    lookup_request,
)
from daimon.core.stores.github_connect import digest
from daimon.core.stores.github_connect_notices import ConnectNotice
from daimon.core.stores.github_personal_links import mint_link
from daimon.core.stores.tenants import get_tenant

import discord

__all__ = ["press_in_dm", "show_connected", "show_expired", "show_ready", "show_settled"]

EXPIRED: Final = "Stopped waiting for GitHub access. Ask again any time."
_OVER: Final = "This request is over. Ask again any time."
_LINK: Final = "Open GitHub to link your account.\nThe link works for 10 minutes."
_NONE: Final = discord.AllowedMentions.none()
#: How far back a sign-in card is looked for. Its message id is not kept.
_HISTORY: Final = 100

Button = discord.ui.Button[Any]
log = structlog.get_logger(__name__)


def _button(request: AccessRequest, label: str, action: str) -> Button:
    # Persistent ids: the bot's listener answers these after any restart.
    return Button(label=label, custom_id=f"github_request:{request.id}:{action}")


def _cancel(request: AccessRequest) -> Button:
    return _button(request, "Cancel request", "cancel")


def _card(
    request: AccessRequest, text: str, *, server: str | None, buttons: Sequence[Button] = ()
) -> discord.ui.LayoutView:
    title, detail = (
        discord.utils.escape_markdown(part)
        for part in dm_card_parts(text, server=server, repo_names=request.repo_names)
    )
    return card_view(detail, title=title, controls=card_rows(buttons))


async def press_in_dm(
    interaction: discord.Interaction,
    runtime: DiscordRuntime,
    request: AccessRequest,
    tenant: TenantRow,
    account_id: uuid.UUID,
    action: str,
) -> None:
    """`account_id` pressed their own card; the caller checked that it is theirs and in place."""
    await acknowledge(interaction)
    server = server_name(interaction.client, tenant.external_id)

    async def show(view: discord.ui.LayoutView) -> None:
        await interaction.edit_original_response(**card_edit(view), allowed_mentions=_NONE)

    async def say(text: str, *buttons: Button) -> None:
        await show(_card(request, text, server=server, buttons=buttons))

    if action == "cancel":
        # Always possible, since it only takes back: also after leaving the server.
        async with runtime.sessionmaker.begin() as session:
            cancelled = await cancel_request(
                session, tenant_id=tenant.id, request_id=request.id, account_id=account_id
            )
        await say("Request cancelled." if cancelled else _OVER)
        return
    try:
        presser = await card_presser(interaction, runtime, tenant.id)
    except PressRefused as refused:
        await tell_presser(interaction, str(refused))
        return
    async with runtime.sessionmaker() as session:
        over = await private_chat_over(
            session,
            tenant_id=tenant.id,
            account_id=account_id,
            platform="discord",
            scope_id=request.thread_id,
        )
    if over is not None:
        await tell_presser(interaction, over)
        return
    if request.status == "expired" or request.expires_at <= datetime.now(UTC):
        await say(EXPIRED)
        return
    if request.status not in ("open", "waiting_github"):
        await say(_OVER)
        return
    if action == "link":
        root = runtime.settings.mcp.app_root_url
        if root is None:
            await tell_presser(interaction, "GitHub linking is unavailable.")
            return
        async with runtime.sessionmaker.begin() as session:
            url = await mint_link(
                session,
                tenant_id=tenant.id,
                account_id=account_id,
                platform="discord",
                platform_user_id=presser.user_id,
                root_url=root,
            )
        await say(
            _LINK,
            Button(label="Open GitHub", style=discord.ButtonStyle.link, url=url),
            _button(request, "Get a new link", "link"),
            _cancel(request),
        )
        return
    if action not in ("approve", "connect") or not presser.admin:
        await tell_presser(interaction, "Only a server admin can approve GitHub requests.")
        return
    refusal = PERSON_WAIT_ERROR if is_person_wait(request) else None
    refusal = refusal or await agent_refusal(runtime, request)
    if refusal is not None:
        await tell_presser(interaction, refusal)
        return
    try:
        async with runtime.sessionmaker.begin() as session:
            await sync_connect_admin(
                session,
                tenant_id=tenant.id,
                platform="discord",
                platform_user_id=presser.user_id,
                is_platform_admin=presser.admin,
            )
        if action == "approve":
            if await approve_connected(
                runtime.sessionmaker,
                tenant_id=tenant.id,
                request_id=request.id,
                account_id=account_id,
            ):
                await say(added_text(request.agent_name))
            return
        url, changed = await approve_with_connect(
            runtime.sessionmaker,
            settings=runtime.settings,
            tenant_id=tenant.id,
            platform="discord",
            admin_user_id=presser.user_id,
            is_admin=presser.admin,
            request_id=request.id,
            account_id=account_id,
            origin=ConnectOrigin(
                workspace_label=server,
                requester_label=interaction.user.display_name,
                parent_channel_id=request.parent_channel_id,
                thread_id=request.thread_id,
                followup_token=None,
                followup_expires_at=None,
            ),
        )
    except ValueError as error:
        await tell_presser(interaction, safe_github_error(error))
        return
    if not changed:
        return  # Another press answered it a moment ago, and its card is on the way.
    card = await resolve_connect_card(
        runtime.sessionmaker,
        runtime.settings,
        tenant_id=tenant.id,
        platform="discord",
        workspace_id=tenant.external_id,
        agent_name=request.agent_name,
        agent_id=request.ma_agent_id,
        requested_repo=", ".join(request.repo_names),
    )
    controls = card_rows([connect_button(url), _cancel(request)])
    await show(connect_card(card, controls=controls, server=server))


async def _posted(
    client: discord.Client, runtime: DiscordRuntime, request: AccessRequest
) -> tuple[discord.PartialMessage | None, str | None]:
    """The request's card, when it was posted, and the name of its server."""
    async with runtime.sessionmaker() as session:
        tenant = await get_tenant(session, request.tenant_id)
        delivery = await get_delivery(
            session,
            tenant_id=request.tenant_id,
            request_id=request.id,
            recipient_account_id=request.requester_account_id,
        )
    server = None if tenant is None else server_name(client, tenant.external_id)
    if delivery is None or delivery.message_id is None:
        return None, server
    channel = client.get_partial_messageable(int(request.parent_channel_id))
    return channel.get_partial_message(int(delivery.message_id)), server


async def show_expired(
    client: discord.Client, runtime: DiscordRuntime, request: AccessRequest
) -> bool:
    """Say on the card that the wait ended; False to try again later."""
    message, server = await _posted(client, runtime, request)
    try:
        if message is not None:
            view = _card(request, EXPIRED, server=server)
            await message.edit(**card_edit(view), allowed_mentions=_NONE)
    except (discord.NotFound, discord.Forbidden):
        pass  # The card is gone, and nothing else is posted for it.
    except discord.HTTPException:
        return False
    return True


async def show_settled(
    client: discord.Client, runtime: DiscordRuntime, request: AccessRequest
) -> bool:
    """Replace a DM's admin-step card with the committed personal outcome."""
    message, server = await _posted(client, runtime, request)
    if message is None or request.dm_settled_outcome is None:
        return message is None
    text = settled_card_text("refused" if request.dm_settled_outcome == "refused" else "limit")
    buttons = (
        (
            Button(
                label="Use another GitHub account",
                custom_id=f"github_person_link:{request.requester_account_id}",
            ),
        )
        if request.dm_settled_outcome == "refused"
        else ()
    )
    try:
        await message.edit(
            **card_edit(_card(request, text, server=server, buttons=buttons)),
            allowed_mentions=_NONE,
        )
    except (discord.NotFound, discord.Forbidden):
        return True
    except discord.HTTPException:
        return False
    return True


async def show_ready(
    client: discord.Client, runtime: DiscordRuntime, request_id: uuid.UUID
) -> None:
    """The agent goes on: a card that still waits says so. One that already says how it ended
    is left alone, and the work never waits for it."""
    async with runtime.sessionmaker() as session:
        request = await lookup_request(session, request_id=request_id)
    if request is None or request.status != "ready":
        return
    message, server = await _posted(client, runtime, request)
    try:
        if message is not None and _buttons(await message.fetch()):
            text = f"✓ GitHub access is ready. {request.agent_name} is continuing."
            view = _card(request, text, server=server)
            await message.edit(**card_edit(view), allowed_mentions=_NONE)
    except (discord.HTTPException, aiohttp.ClientError, TimeoutError) as err:
        log.info("discord.github_request.card_not_changed", error=str(err))


def _buttons(message: discord.Message) -> list[Button]:
    view = discord.ui.LayoutView.from_message(message, timeout=None)
    return [item for item in view.walk_children() if isinstance(item, discord.ui.Button)]


def _holds_link(message: discord.Message, token_hash: str) -> bool:
    """Whether a button of `message` opens the GitHub page of this sign-in link."""
    urls = [button.url for button in _buttons(message) if button.url]
    return any(digest(url.rstrip("/").rpartition("/")[2]) == token_hash for url in urls)


async def show_connected(
    client: discord.Client, runtime: DiscordRuntime, tenant: TenantRow, notice: ConnectNotice
) -> None:
    """GitHub confirmed what a card in a direct message asked for: that card says what is next.

    A request that goes on by itself needs no more words. One whose repo was not among the
    connected ones asks its question again. A card that is gone gets one short message.
    """
    assert notice.origin_parent_channel_id is not None and notice.origin_thread_id is not None
    server = server_name(client, tenant.external_id)
    async with runtime.sessionmaker() as session:
        requests = await list_thread_requests(
            session, tenant_id=tenant.id, platform="discord", thread_id=notice.origin_thread_id
        )
    channel = client.get_partial_messageable(int(notice.origin_parent_channel_id))
    card = None
    async for message in channel.history(limit=_HISTORY):
        if _holds_link(message, notice.token_hash):
            card = message
            break
    connected = {repo["name"].casefold() for repo in notice.connected_repos}
    view = _ready_view(notice.text, server)
    for request, message_id in requests:
        goes_on = request.status == "ready" or request.approved_by_account_id is not None
        if card is None or message_id != str(card.id):
            if card is None and goes_on and connected & {n.casefold() for n in request.repo_names}:
                return
            continue
        if goes_on or request.status != "open":
            return  # `show_ready`, the agent or the end of the wait changes it.
        async with runtime.sessionmaker() as session:
            names = tuple(await connected_names(session, request))
        ask = requester_card(
            request, connected_names=names, asker_is_admin=True, ability="write", in_dm=True
        )
        title, _, detail = ask.text.partition("\n")
        got = ", ".join(repo["name"] for repo in notice.connected_repos)
        text = ask.text if names else f"{title}\nYou connected {got} only. {detail}"
        primary = _button(request, ask.primary or "", "approve" if names else "connect")
        view = _card(request, text, server=server, buttons=(primary, _cancel(request)))
    if card is not None:
        await card.edit(**card_edit(view), allowed_mentions=_NONE)
    else:
        await channel.send(view=view, allowed_mentions=_NONE)


def _ready_view(text: str, server: str | None) -> discord.ui.LayoutView:
    title, body = dm_card_parts(text, server=server, repo_names=[])
    return card_view(
        discord.utils.escape_markdown(body), title=discord.utils.escape_markdown(title)
    )
