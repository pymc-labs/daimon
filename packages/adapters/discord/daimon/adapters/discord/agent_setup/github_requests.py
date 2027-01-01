"""Actions on requester-bound GitHub cards in the originating Discord thread."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import aiohttp
import structlog
from daimon.adapters.discord.agent_setup.github_card_ui import github_card
from daimon.adapters.discord.agent_setup.github_connect_card import connect_card
from daimon.adapters.discord.card import card_edit, card_rows, card_view, notice_card
from daimon.adapters.discord.checks import PressRefused, card_presser, is_member_guild_admin
from daimon.adapters.discord.names import server_name
from daimon.adapters.discord.press import acknowledge, tell_presser
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.access_policy import DM_SCOPE_PREFIX, real_thread_id
from daimon.core.card_step import as_notice
from daimon.core.discord_card import component_text
from daimon.core.dm_access import private_chat_over
from daimon.core.github_connect_cards import resolve_connect_card
from daimon.core.github_panel import sync_connect_admin
from daimon.core.github_request_cards import (
    dm_card_parts,
    dm_card_repos,
    dm_card_server,
    requester_card,
)
from daimon.core.github_request_decisions import (
    WAITING,
    ConnectOrigin,
    RequesterUpdate,
    added_text,
    agent_state,
    approve_connected,
    approve_with_connect,
    choices_now,
    decline,
    refusal_text,
    review,
    write_requester_card,
)
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.direct_messages import get_conversation
from daimon.core.stores.github_access_requests import (
    cancel_request,
    dismiss_delivery,
    get_delivery,
    is_person_wait,
    lookup_request,
)
from daimon.core.stores.github_personal_links import mint_link
from daimon.core.stores.github_request_choices import (
    DECISION_LABELS,
    AdminChoices,
    ConnectFirst,
)
from daimon.core.stores.identity import (
    find_platform_principal,
    list_platform_principals_for_account,
)
from daimon.core.stores.tenants import get_tenant

import discord

log = structlog.get_logger(__name__)


def _requester_view(request_id: uuid.UUID, update: RequesterUpdate) -> discord.ui.LayoutView:
    # A persistent id: the bot's listener answers it after any restart.
    cancel: discord.ui.Button[Any] = discord.ui.Button(
        label="Cancel request", custom_id=f"github_request:{request_id}:cancel"
    )
    return github_card(update.text, controls=card_rows([cancel] if update.can_cancel else []))


def _connect_view(choices: AdminChoices) -> discord.ui.LayoutView:
    """The question of an admin's own card, once its repo has to be connected first."""
    own = requester_card(choices.request, choices=choices)
    title, _, detail = own.public_text.partition("\n")
    buttons: list[discord.ui.Button[Any]] = [
        discord.ui.Button(
            label=own.primary,
            style=discord.ButtonStyle.primary,
            custom_id=f"github_request:{choices.request.id}:connect",
        ),
        discord.ui.Button(
            label="Cancel request", custom_id=f"github_request:{choices.request.id}:cancel"
        ),
    ]
    return card_view(detail, title=title, controls=card_rows(buttons))


async def update_requester_card(
    client: discord.Client, runtime: DiscordRuntime, request_id: uuid.UUID
) -> None:
    """Make the asker's in-thread card say how their request stands now.

    A card or thread that is gone, or that Daimon can't reach, is tried once and leaves a log
    line. The decision stands."""
    async with runtime.sessionmaker() as session:
        request = await lookup_request(session, request_id=request_id)
        if request is None:
            return
        delivery = await get_delivery(
            session,
            tenant_id=request.tenant_id,
            request_id=request.id,
            recipient_account_id=request.requester_account_id,
        )
    thread_id = real_thread_id(request.thread_id)
    if delivery is None or delivery.message_id is None or thread_id is None:
        return
    message_id = delivery.message_id

    async def write(update: RequesterUpdate) -> bool:
        try:
            thread = await client.fetch_channel(int(thread_id))
            if not isinstance(thread, discord.Thread):
                return False
            await thread.get_partial_message(int(message_id)).edit(
                **card_edit(_requester_view(request_id, update)),
                allowed_mentions=discord.AllowedMentions.none(),
            )
        except (discord.DiscordException, aiohttp.ClientError, OSError, ValueError) as error:
            log.info("discord.github_request.card_not_changed", error=str(error))
            return False
        return True

    await write_requester_card(runtime.sessionmaker, request_id, write)


async def _unavailable(interaction: discord.Interaction) -> None:
    text = "This request is unavailable."
    if interaction.guild_id is None:
        await tell_presser(interaction, text)
    else:
        await interaction.response.send_message(view=notice_card(text), ephemeral=True)


async def handle_request_card(interaction: discord.Interaction, runtime: DiscordRuntime) -> bool:
    data = interaction.data or {}
    custom_id = str(data.get("custom_id") or "")
    if custom_id.startswith("github_person_link:"):
        if interaction.guild_id is None:
            await acknowledge(interaction)
        try:
            account_id = uuid.UUID(custom_id.removeprefix("github_person_link:"))
        except ValueError:
            account_id = None
        if account_id is None:
            if interaction.guild_id is None:
                await tell_presser(interaction, "This link is unavailable.")
            else:
                await interaction.response.send_message(
                    view=notice_card("This link is unavailable."), ephemeral=True
                )
            return True
        tenant_id = (
            derive_tenant_uuid(platform="discord", workspace_id=str(interaction.guild_id))
            if interaction.guild_id is not None
            else None
        )
        async with runtime.sessionmaker() as session:
            if tenant_id is None:
                principals = await list_platform_principals_for_account(
                    session, account_id=account_id
                )
                bound = [
                    row
                    for row in principals
                    if row.platform == "discord" and row.external_id == str(interaction.user.id)
                ]
                if len(bound) == 1:
                    tenant_id = bound[0].tenant_id
            principal = (
                await find_platform_principal(
                    session,
                    tenant_id=tenant_id,
                    platform="discord",
                    external_id=str(interaction.user.id),
                )
                if tenant_id is not None
                else None
            )
        root = runtime.settings.mcp.app_root_url
        if (
            tenant_id is None
            or principal is None
            or principal.account_id != account_id
            or root is None
        ):
            if interaction.guild_id is None:
                await tell_presser(interaction, "This link is unavailable.")
            else:
                await interaction.response.send_message(
                    view=notice_card("This link is unavailable."), ephemeral=True
                )
            return True
        if interaction.guild_id is None:
            try:
                await card_presser(interaction, runtime, tenant_id)
            except PressRefused as refused:
                await tell_presser(interaction, str(refused))
                return True
            async with runtime.sessionmaker() as session:
                conversation = await get_conversation(
                    session,
                    platform="discord",
                    route_key=str(interaction.channel_id),
                    external_user_id=str(interaction.user.id),
                )
                over = (
                    "This private chat is over. Ask again in your direct message."
                    if conversation is None or conversation.account_id != account_id
                    else await private_chat_over(
                        session,
                        tenant_id=tenant_id,
                        account_id=account_id,
                        platform="discord",
                        scope_id=conversation.scope_id,
                    )
                )
            if over is not None:
                await tell_presser(interaction, over)
                return True
        async with runtime.sessionmaker.begin() as session:
            url = await mint_link(
                session,
                tenant_id=tenant_id,
                account_id=account_id,
                platform="discord",
                platform_user_id=str(interaction.user.id),
                root_url=str(root),
            )
        if interaction.guild_id is None:
            async with runtime.sessionmaker() as session:
                tenant = await get_tenant(session, tenant_id)
            name = server_name(interaction.client, tenant.external_id) if tenant else None
            # A denial saves no request: only the pressed card knows which repo it was about,
            # and which server while the bot's own list of servers is still empty.
            message = interaction.message
            pressed = component_text(message.components if message else [])
            title, detail = dm_card_parts(
                "Link GitHub.\nOpen GitHub to link your account.",
                server=name or dm_card_server(pressed),
                repo_names=dm_card_repos("\n".join(pressed)),
                escape=discord.utils.escape_markdown,
            )
            await interaction.edit_original_response(
                view=card_view(
                    detail,
                    title=title,
                    controls=card_rows(
                        [
                            discord.ui.Button(
                                label="Link GitHub", style=discord.ButtonStyle.link, url=url
                            ),
                            discord.ui.Button(
                                label="Get a new link",
                                custom_id=f"github_person_link:{account_id}",
                            ),
                        ]
                    ),
                ),
                allowed_mentions=discord.AllowedMentions.none(),
            )
            return True
        await interaction.response.send_message(
            view=github_card(
                "Link GitHub.",
                controls=card_rows(
                    [
                        discord.ui.Button(
                            label="Link GitHub", style=discord.ButtonStyle.link, url=url
                        )
                    ]
                ),
            ),
            ephemeral=True,
        )
        return True
    if not custom_id.startswith("github_request:"):
        return False
    parts = custom_id.split(":")
    if len(parts) not in (3, 4) or parts[2] not in {
        "review",
        "approve",
        "connect",
        "decline",
        "hide",
        "cancel",
        "link",
    }:
        await _unavailable(interaction)
        return True
    try:
        request_id = uuid.UUID(parts[1])
    except ValueError:
        await _unavailable(interaction)
        return True
    async with runtime.sessionmaker() as session:
        request = await lookup_request(session, request_id=request_id)
        tenant = await get_tenant(session, request.tenant_id) if request else None
        principal = (
            await find_platform_principal(
                session,
                tenant_id=request.tenant_id,
                platform="discord",
                external_id=str(interaction.user.id),
            )
            if request
            else None
        )
        delivery = (
            await get_delivery(
                session,
                tenant_id=request.tenant_id,
                request_id=request_id,
                recipient_account_id=principal.account_id,
            )
            if request and principal
            else None
        )
    if (
        request is None
        or tenant is None
        or interaction.message is None
        or str(interaction.channel_id)
        != (real_thread_id(request.thread_id) or request.parent_channel_id)
    ):
        await _unavailable(interaction)
        return True
    action = parts[2]
    shared_action = action == "review" or len(parts) == 4
    deferred = False

    async def reply(text: str) -> None:
        if deferred and not shared_action:
            await interaction.followup.send(view=notice_card(text), ephemeral=True)
        elif deferred:
            # The private review card itself becomes the answer.
            await interaction.edit_original_response(**card_edit(notice_card(text)))
        else:
            await interaction.response.send_message(view=notice_card(text), ephemeral=True)

    async def edit_card(view: discord.ui.LayoutView) -> None:
        if deferred:
            await interaction.edit_original_response(**card_edit(view))
        else:
            await interaction.response.edit_message(**card_edit(view))

    own_card = (
        not shared_action
        and principal is not None
        and principal.account_id == request.requester_account_id
    )

    async def show_result(
        view: discord.ui.LayoutView, *, while_open: discord.ui.LayoutView | None = None
    ) -> None:
        """After a decision: a private card says what was pressed, the requester's own card how
        the request stands. `while_open` is that card while the request still waits for them.
        Without either that card stays, and the presser gets a notice."""
        if not own_card:
            await edit_card(view)
            return

        async def write(update: RequesterUpdate) -> bool:
            nonlocal deferred
            asks = while_open if update.is_open else None
            await edit_card(asks or _requester_view(request_id, update))
            deferred = True
            return True

        asks_again = while_open is not None
        written = await write_requester_card(
            runtime.sessionmaker, request_id, write, asks=asks_again
        )
        if not (written or asks_again or action == "connect"):  # The link answers a Connect.
            await reply("This request is unavailable.")

    async def update_other_card() -> None:
        if not own_card:
            await update_requester_card(interaction.client, runtime, request_id)

    async def refusal(error: ValueError) -> None:
        await reply(refusal_text(error, reviewed=shared_action))

    if shared_action:
        if (
            not request.admin_card_message_id
            or (str(interaction.message.id) if action == "review" else parts[3])
            != request.admin_card_message_id
        ):
            await _unavailable(interaction)
            return True
        guild = interaction.client.get_guild(int(tenant.external_id))
        if guild is None:
            await _unavailable(interaction)
            return True
        # Review opens a private response; a decision updates its existing
        # private review card so its buttons cannot be clicked again.
        await interaction.response.defer(ephemeral=True, thinking=action == "review")
        deferred = True
        member = guild.get_member(interaction.user.id)
        if member is None:
            try:
                member = await guild.fetch_member(interaction.user.id)
            except discord.HTTPException:
                await reply("This request is unavailable.")
                return True
        if not is_member_guild_admin(member, guild_owner_id=guild.owner_id):
            await reply("Only a server admin can review GitHub requests.")
            return True
        async with runtime.sessionmaker.begin() as session:
            await sync_connect_admin(
                session,
                tenant_id=request.tenant_id,
                platform="discord",
                platform_user_id=str(interaction.user.id),
                is_platform_admin=True,
            )
            principal = await find_platform_principal(
                session,
                tenant_id=request.tenant_id,
                platform="discord",
                external_id=str(interaction.user.id),
            )
        if action == "review":
            choices = await review(
                runtime.sessionmaker,
                runtime.anthropic,
                request=request,
                account_id=principal.account_id if principal else None,
            )
            if choices is None or choices.closed is not None:
                await reply((choices and choices.closed) or "This request is unavailable.")
                return True
            # Persistent ids: the bot's listener answers these, not this view.
            decisions: list[discord.ui.Item[Any]] = [
                discord.ui.Button[Any](
                    label=DECISION_LABELS[decision],
                    custom_id=f"github_request:{request_id}:{decision}:{request.admin_card_message_id}",
                )
                for decision in choices.offered
            ]
            details = card_view(
                "\n".join(choices.lines(discord.utils.escape_markdown)),
                title=f"{request.agent_name} needs GitHub access",
                controls=card_rows(decisions),
            )
            await interaction.edit_original_response(**card_edit(details))
            return True
    elif (
        principal is None
        or delivery is None
        or delivery.dismissed_at is not None
        or delivery.message_id != str(interaction.message.id)
    ):
        await _unavailable(interaction)
        return True
    if principal is None:
        await reply("This request is unavailable.")
        return True
    if request.thread_id.startswith(DM_SCOPE_PREFIX):
        from daimon.adapters.discord.dm_github_requests import press_in_dm

        await press_in_dm(interaction, runtime, request, tenant, principal.account_id, action)
        return True
    if action == "link":
        if principal.account_id != request.requester_account_id:
            await reply("Only the requester can use this.")
            return True
        root = runtime.settings.mcp.app_root_url
        if root is None:
            await reply("GitHub linking is unavailable.")
            return True
        await interaction.response.defer(ephemeral=True, thinking=True)
        async with runtime.sessionmaker.begin() as session:
            url = await mint_link(
                session,
                tenant_id=request.tenant_id,
                account_id=principal.account_id,
                platform="discord",
                platform_user_id=str(interaction.user.id),
                root_url=root,
            )
        if is_person_wait(request):
            await interaction.followup.send(
                view=github_card(
                    "Link GitHub so Daimon can check that you have access "
                    "to what this request needs.",
                    controls=card_rows(
                        [
                            discord.ui.Button(
                                label="Link GitHub", style=discord.ButtonStyle.link, url=url
                            )
                        ]
                    ),
                ),
                ephemeral=True,
            )
            return True
        from daimon.adapters.discord.agent_setup.github_home import connect_button

        card = await resolve_connect_card(
            runtime.sessionmaker,
            runtime.settings,
            tenant_id=request.tenant_id,
            platform="discord",
            workspace_id=tenant.external_id,
            agent_name=request.agent_name,
            agent_id=request.ma_agent_id,
        )
        await interaction.followup.send(
            view=connect_card(card, controls=card_rows([connect_button(url)])), ephemeral=True
        )
        return True
    if action == "cancel":
        async with runtime.sessionmaker.begin() as session:
            cancelled = await cancel_request(
                session,
                tenant_id=request.tenant_id,
                request_id=request_id,
                account_id=principal.account_id,
            )
        await show_result(
            github_card("Request cancelled." if cancelled else "This request is unavailable.")
        )
        return True
    guild = interaction.client.get_guild(int(tenant.external_id))
    if guild is None:
        await reply("This request is unavailable.")
        return True
    member = guild.get_member(interaction.user.id)
    if not deferred and (member is None or action == "connect"):
        # This is the requester's thread card. Keep its edit target when the member
        # lookup, or what a Connect press does before its link, needs more than
        # Discord's response window.
        await interaction.response.defer(thinking=False)
        deferred = True
    if member is None:
        try:
            member = await guild.fetch_member(interaction.user.id)
        except discord.HTTPException:
            await reply("This request is unavailable.")
            return True
    is_admin = is_member_guild_admin(member, guild_owner_id=guild.owner_id)
    if action == "hide":
        async with runtime.sessionmaker.begin() as session:
            hidden = await dismiss_delivery(
                session,
                tenant_id=request.tenant_id,
                request_id=request_id,
                account_id=principal.account_id,
            )
        await edit_card(
            github_card("Hidden for you." if hidden else "This request is unavailable.")
        )
        return True
    if not is_admin:
        await reply("Only a server admin can approve GitHub requests.")
        return True
    if action == "decline":
        try:
            declined = await decline(
                runtime.sessionmaker, tenant_id=request.tenant_id, request=request
            )
        except ValueError as error:
            await refusal(error)
            return True
        await show_result(github_card("Declined." if declined else "This request is unavailable."))
        if declined:
            await update_other_card()
        return True
    agent = await agent_state(runtime.anthropic, runtime.sessionmaker, request)
    if action == "approve":
        try:
            approved = await approve_connected(
                runtime.sessionmaker,
                tenant_id=request.tenant_id,
                request_id=request_id,
                account_id=principal.account_id,
                agent=agent,
            )
        except ValueError as error:
            if own_card and isinstance(error, ConnectFirst):
                # It has no review to open again, so it gets the button that works.
                choices = await choices_now(
                    runtime.sessionmaker,
                    request_id=request_id,
                    account_id=principal.account_id,
                    agent=agent,
                )
                if choices is not None and choices.adds == "connect":
                    await show_result(github_card(WAITING.text), while_open=_connect_view(choices))
            await refusal(error)
            return True
        await show_result(
            github_card(
                added_text(request.agent_name) if approved else "This request is unavailable."
            )
        )
        if approved:
            await update_other_card()
        return True
    try:
        url, changed = await approve_with_connect(
            runtime.sessionmaker,
            settings=runtime.settings,
            tenant_id=request.tenant_id,
            platform="discord",
            admin_user_id=str(member.id),
            is_admin=is_member_guild_admin(member, guild_owner_id=guild.owner_id),
            request_id=request_id,
            account_id=principal.account_id,
            origin=ConnectOrigin(
                workspace_label=guild.name,
                requester_label=member.display_name,
                parent_channel_id=request.parent_channel_id,
                thread_id=request.thread_id,
                followup_token=f"{interaction.application_id}:{interaction.token}",
                followup_expires_at=datetime.now(UTC) + timedelta(minutes=15),
            ),
            agent=agent,
        )
    except ValueError as error:
        await refusal(error)
        return True
    if not changed:
        await reply("This request is unavailable.")
        return True
    from daimon.adapters.discord.agent_setup.github_home import connect_button

    # The link the presser waits for comes after this card.
    await as_notice(lambda: show_result(github_card(WAITING.text)), call="discord.waiting_card")
    card = await resolve_connect_card(
        runtime.sessionmaker,
        runtime.settings,
        tenant_id=request.tenant_id,
        platform="discord",
        workspace_id=tenant.external_id,
        agent_name=request.agent_name,
        agent_id=request.ma_agent_id,
    )
    await interaction.followup.send(
        view=connect_card(card, controls=card_rows([connect_button(url)])), ephemeral=True
    )
    await update_other_card()
    return True
