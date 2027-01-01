"""A GitHub access request in its asker's own direct message: one card, changed in place.

`daimon.core.github_request_cards.dm_card_parts` holds what it always says: the server and the
repo. The agent's tool posts it; a press, the end of the wait and GitHub's confirmation change
that same card, and nothing else is posted.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from functools import partial
from typing import Any, Final, Literal

import aiohttp
import structlog
from daimon.adapters.discord.agent_setup.github_connect_card import connect_card
from daimon.adapters.discord.agent_setup.github_home import connect_button
from daimon.adapters.discord.card import card_edit, card_rows, card_view
from daimon.adapters.discord.checks import PressRefused, card_presser
from daimon.adapters.discord.names import server_name
from daimon.adapters.discord.press import acknowledge, tell_presser
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.discord_card import component_text
from daimon.core.dm_access import private_chat_over
from daimon.core.github_connect_cards import resolve_connect_card
from daimon.core.github_panel import sync_connect_admin
from daimon.core.github_request_cards import (
    ShownServer,
    continuation_card_text,
    dm_card_parts,
    dm_card_server,
    requester_card,
)
from daimon.core.github_request_decisions import (
    EXPIRED_TEXT,
    WAITING,
    ConnectOrigin,
    RequesterUpdate,
    agent_state,
    approve_connected,
    approve_with_connect,
    refusal_text,
    requester_update,
    review,
    write_requester_card,
)
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    added_by_admin,
    cancel_request,
    get_delivery,
    list_thread_requests,
    lookup_request,
)
from daimon.core.stores.github_connect import digest
from daimon.core.stores.github_connect_notices import ConnectNotice
from daimon.core.stores.github_personal_links import mint_link
from daimon.core.stores.github_request_choices import CONNECT_FIRST_TEXT, AdminChoices, ConnectFirst
from daimon.core.stores.tenants import get_tenant

import discord

__all__ = ["press_in_dm", "show_connected", "show_expired", "show_ready"]

EXPIRED: Final = EXPIRED_TEXT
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
    request: AccessRequest,
    text: str,
    *,
    server: str | ShownServer | None,
    buttons: Sequence[Button] = (),
    names_repos: bool = False,
) -> discord.ui.LayoutView:
    """`names_repos` as on `RequestCard`."""
    title, detail = dm_card_parts(
        text,
        server=server,
        repo_names=[] if names_repos else request.repo_names,
        escape=discord.utils.escape_markdown,
    )
    return card_view(detail, title=title, controls=card_rows(buttons))


def _ask_card(
    choices: AdminChoices, *, server: str | ShownServer | None, lead: str
) -> discord.ui.LayoutView:
    """The question again, to an asker who can answer it themselves. `lead` says why they have
    to connect the repo first."""
    request = choices.request
    ask = requester_card(request, choices=choices, in_dm=True)
    text = ask.text
    if choices.adds == "connect":
        title, _, detail = text.partition("\n")
        text = f"{title}\n{lead} {detail}"
    buttons = [_button(request, ask.primary, choices.adds)] if ask.primary and choices.adds else []
    if ask.secondary:
        buttons.append(_cancel(request))
    return _card(request, text, server=server, buttons=buttons, names_repos=ask.names_repos)


async def _settle(
    runtime: DiscordRuntime,
    request: AccessRequest,
    show: Callable[[discord.ui.LayoutView], Awaitable[object]],
    *,
    server: str | ShownServer | None,
    lead: str | None = None,
    link: tuple[Literal["open", "waiting_github"], discord.ui.LayoutView] | None = None,
) -> bool:
    """Put on the asker's card how the request stands, and look again after each write.

    `lead` begins the question of a request that is still open. `link` is a card with a link, and
    the state it was made for: in any other state the card shows what that state has. With neither
    the card of an open request stays. So does the card of one that waits for GitHub, which the
    press that opened GitHub shows, unless this has written an older state. Answers whether this
    or that press says something."""
    wrote = others = False

    async def write(update: RequesterUpdate) -> bool:
        nonlocal wrote, others
        live = "open" if update.is_open else "waiting_github" if update == WAITING else None
        if update == WAITING and link is None and not wrote:
            others = True
            return False
        if link is not None and link[0] == live:
            view = link[1]
        elif live == "open":
            choices = await review(
                runtime.sessionmaker,
                runtime.anthropic,
                request=request,
                account_id=request.requester_account_id,
            )
            if (
                choices is None
                or requester_update(choices.request, now=datetime.now(UTC)) != update
            ):
                return True  # It changed while the provider was asked: look again.
            view = _ask_card(choices, server=server, lead=lead or CONNECT_FIRST_TEXT)
        else:
            buttons = [_cancel(request)] if live else []
            view = _card(request, update.text, server=server, buttons=buttons)
        await show(view)
        wrote = True
        return True

    asks = lead is not None or link is not None
    written = await write_requester_card(runtime.sessionmaker, request.id, write, asks=asks)
    return written or others


def _named_on(message: discord.Message | None) -> ShownServer | None:
    """The server a card already names: the bot's own list of servers is empty after a restart."""
    return dm_card_server(component_text(message.components)) if message else None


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
    name = server_name(interaction.client, tenant.external_id)
    server = name or _named_on(interaction.message)

    async def show(view: discord.ui.LayoutView) -> None:
        await interaction.edit_original_response(**card_edit(view), allowed_mentions=_NONE)

    settle = partial(_settle, runtime, request, show, server=server)

    async def refuse(text: str) -> None:
        # The line goes under the card as it was read, which may have ended since.
        await tell_presser(interaction, text)
        await settle()

    async def outcome() -> None:
        if not await settle():
            await tell_presser(interaction, "This request is unavailable.")

    if action == "cancel":
        # Always possible, since it only takes back: also after leaving the server.
        async with runtime.sessionmaker.begin() as session:
            await cancel_request(
                session, tenant_id=tenant.id, request_id=request.id, account_id=account_id
            )
        await outcome()
        return
    try:
        presser = await card_presser(interaction, runtime, tenant.id)
    except PressRefused as refused:
        await refuse(str(refused))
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
        await refuse(over)
        return

    if action == "link":
        root = runtime.settings.mcp.app_root_url
        if root is None:
            await refuse("GitHub linking is unavailable.")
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
        buttons = [
            Button(label="Open GitHub", style=discord.ButtonStyle.link, url=url),
            _button(request, "Get a new link", "link"),
            _cancel(request),
        ]
        await settle(link=("open", _card(request, _LINK, server=server, buttons=buttons)))
        return
    if action not in ("approve", "connect") or not presser.admin:
        await refuse("Only a server admin can approve GitHub requests.")
        return
    agent = await agent_state(runtime.anthropic, runtime.sessionmaker, request)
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
            await approve_connected(
                runtime.sessionmaker,
                tenant_id=tenant.id,
                request_id=request.id,
                account_id=account_id,
                agent=agent,
            )
            await outcome()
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
                workspace_label=name,
                requester_label=interaction.user.display_name,
                parent_channel_id=request.parent_channel_id,
                thread_id=request.thread_id,
                followup_token=None,
                followup_expires_at=None,
            ),
            agent=agent,
        )
    except ConnectFirst as error:
        await settle(lead=refusal_text(error, reviewed=False))
        return
    except ValueError as error:
        await refuse(refusal_text(error, reviewed=False))
        return
    if not changed:
        await outcome()
        return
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
    await settle(link=("waiting_github", connect_card(card, controls=controls, server=server)))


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


async def show_ready(
    client: discord.Client, runtime: DiscordRuntime, request_id: uuid.UUID
) -> None:
    """The agent goes on: a card that still waits says so. One that already says how it ended
    is left alone."""
    async with runtime.sessionmaker() as session:
        request = await lookup_request(session, request_id=request_id)
        if request is None or request.status != "ready":
            return
        by_admin = await added_by_admin(session, request)
    message, server = await _posted(client, runtime, request)
    try:
        if message is not None and _buttons(shown := await message.fetch()):
            text = continuation_card_text(request, added_by_admin=by_admin)
            view = _card(request, text, server=server or _named_on(shown))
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
    server = server or _named_on(card)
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
        got = ", ".join(repo["name"] for repo in notice.connected_repos)

        async def show(asks: discord.ui.LayoutView, at: discord.Message = card) -> None:
            await at.edit(**card_edit(asks), allowed_mentions=_NONE)

        lead = f"You connected {got} only."
        await _settle(runtime, request, show, server=server, lead=lead)
        return
    if card is not None:
        await card.edit(**card_edit(view), allowed_mentions=_NONE)
    else:
        await channel.send(view=view, allowed_mentions=_NONE)


def _ready_view(text: str, server: str | ShownServer | None) -> discord.ui.LayoutView:
    title, body = dm_card_parts(
        text, server=server, repo_names=[], escape=discord.utils.escape_markdown
    )
    return card_view(body, title=title)
