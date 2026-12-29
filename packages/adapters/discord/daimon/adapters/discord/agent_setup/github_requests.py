"""Actions on requester-bound GitHub cards in the originating Discord thread."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from daimon.adapters.discord.agent_setup.github_card_ui import github_card
from daimon.adapters.discord.agent_setup.github_connect_card import connect_card
from daimon.adapters.discord.card import card_edit, card_rows, card_view, notice_card
from daimon.adapters.discord.checks import admin_caller, is_member_guild_admin
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.agent_reach import load_target_facts
from daimon.core.defaults.ma_index import find_agent_by_derived_uuid
from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED
from daimon.core.github_connect_cards import CONNECT_GITHUB_EMOJI, resolve_connect_card
from daimon.core.github_panel import safe_github_error, sync_connect_admin
from daimon.core.github_request_decisions import (
    DECLINED,
    WAITING,
    ConnectOrigin,
    added_text,
    approve_connected,
    approve_with_connect,
    decline,
)
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.operation_policy import TargetFacts, decide_operation
from daimon.core.stores.github_access import list_authorized_repos
from daimon.core.stores.github_access_requests import (
    PERSON_WAIT_ERROR,
    cancel_request,
    dismiss_delivery,
    get_delivery,
    is_person_wait,
    lookup_request,
)
from daimon.core.stores.github_app_installations import get as get_app_installation
from daimon.core.stores.github_installation_coverage import installation_covers_repo
from daimon.core.stores.github_personal_links import mint_link
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.tenants import get_tenant

import discord


async def update_requester_card(
    client: discord.Client,
    runtime: DiscordRuntime,
    request_id: uuid.UUID,
    *,
    text: str,
    can_cancel: bool,
    link_url: str | None = None,
    skip_account_id: uuid.UUID | None = None,
) -> None:
    """Keep the asker's in-thread card in step with an admin decision."""
    async with runtime.sessionmaker() as session:
        request = await lookup_request(session, request_id=request_id)
        if request is None or request.requester_account_id == skip_account_id:
            return
        delivery = await get_delivery(
            session,
            tenant_id=request.tenant_id,
            request_id=request.id,
            recipient_account_id=request.requester_account_id,
        )
    if delivery is None or delivery.message_id is None:
        return
    try:
        thread = await client.fetch_channel(int(request.thread_id))
        if not isinstance(thread, discord.Thread):
            return
        buttons: list[discord.ui.Item[discord.ui.LayoutView]] = []
        if link_url:
            buttons.append(
                discord.ui.Button(
                    label="Connect GitHub",
                    emoji=CONNECT_GITHUB_EMOJI,
                    custom_id=f"github_request:{request.id}:link",
                )
            )
        if can_cancel:
            buttons.append(
                discord.ui.Button(
                    label="Cancel request",
                    custom_id=f"github_request:{request.id}:cancel",
                )
            )
        # Persistent ids: the bot's listener answers these after any restart.
        controls = card_rows(buttons)
        card = (
            await resolve_connect_card(
                runtime.sessionmaker,
                runtime.settings,
                tenant_id=request.tenant_id,
                platform="discord",
                workspace_id=str(thread.guild.id),
                agent_name=request.agent_name,
                agent_id=request.ma_agent_id,
            )
            if link_url
            else None
        )
        view = (
            connect_card(card, controls=controls) if card else github_card(text, controls=controls)
        )
        await thread.get_partial_message(int(delivery.message_id)).edit(
            **card_edit(view), allowed_mentions=discord.AllowedMentions.none()
        )
    except (discord.HTTPException, ValueError):
        return


async def handle_request_card(interaction: discord.Interaction, runtime: DiscordRuntime) -> bool:
    data = interaction.data or {}
    custom_id = str(data.get("custom_id") or "")
    if custom_id.startswith("github_person_link:"):
        try:
            account_id = uuid.UUID(custom_id.removeprefix("github_person_link:"))
        except ValueError:
            account_id = None
        if account_id is None or interaction.guild_id is None:
            await interaction.response.send_message(
                view=notice_card("This link is unavailable."), ephemeral=True
            )
            return True
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(interaction.guild_id))
        async with runtime.sessionmaker() as session:
            principal = await find_platform_principal(
                session,
                tenant_id=tenant_id,
                platform="discord",
                external_id=str(interaction.user.id),
            )
        root = runtime.settings.mcp.app_root_url
        if principal is None or principal.account_id != account_id or root is None:
            await interaction.response.send_message(
                view=notice_card("This link is unavailable."), ephemeral=True
            )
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
        await interaction.response.send_message(
            view=notice_card("This request is unavailable."), ephemeral=True
        )
        return True
    try:
        request_id = uuid.UUID(parts[1])
    except ValueError:
        await interaction.response.send_message(
            view=notice_card("This request is unavailable."), ephemeral=True
        )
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
        or str(interaction.channel_id) != request.thread_id
    ):
        await interaction.response.send_message(
            view=notice_card("This request is unavailable."), ephemeral=True
        )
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

    async def refusal(error: ValueError) -> None:
        await reply(safe_github_error(error))

    if shared_action:
        if (
            not request.admin_card_message_id
            or (str(interaction.message.id) if action == "review" else parts[3])
            != request.admin_card_message_id
        ):
            await interaction.response.send_message(
                view=notice_card("This request is unavailable."), ephemeral=True
            )
            return True
        guild = interaction.client.get_guild(int(tenant.external_id))
        if guild is None:
            await interaction.response.send_message(
                view=notice_card("This request is unavailable."), ephemeral=True
            )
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
        if action in {"approve", "connect", "decline"} and is_person_wait(request):
            await refusal(ValueError(PERSON_WAIT_ERROR))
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
            if request.status not in ("open", "waiting_github"):
                await reply("This request is unavailable.")
                return True
            async with runtime.sessionmaker() as session:
                connected: dict[str, str] = {}
                for repo in await list_authorized_repos(session, tenant_id=request.tenant_id):
                    if repo.status != "active":
                        continue
                    installation = await get_app_installation(
                        session, installation_id=repo.installation_id
                    )
                    if installation_covers_repo(installation, repo.repo_full_name):
                        connected[repo.repo_full_name.casefold()] = repo.repo_full_name
            connected_names = [
                connected[name.casefold()]
                for name in request.repo_names
                if name.casefold() in connected
            ]
            other_count = len(request.repo_names) - len(connected_names)
            repo_lines = [f"Repo: {name}" for name in connected_names]
            if other_count:
                repo_lines.append(f"{other_count} other repo(s) not connected yet")
            # Persistent ids: the bot's listener answers these, not this view.
            decisions: list[discord.ui.Item[Any]] = [
                discord.ui.Button[Any](
                    label=label,
                    custom_id=f"github_request:{request_id}:{decision}:{request.admin_card_message_id}",
                )
                for label, decision in (
                    ("Approve", "approve"),
                    ("Decline", "decline"),
                    ("Connect and add", "connect"),
                )
            ]
            detail = card_view(
                "\n".join(repo_lines),
                title=f"{request.agent_name} needs GitHub access",
                controls=card_rows(decisions),
            )
            await interaction.edit_original_response(**card_edit(detail))
            return True
    elif (
        principal is None
        or delivery is None
        or delivery.dismissed_at is not None
        or delivery.message_id != str(interaction.message.id)
    ):
        await interaction.response.send_message(
            view=notice_card("This request is unavailable."), ephemeral=True
        )
        return True
    if principal is None:
        await reply("This request is unavailable.")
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
            workspace_id=str(interaction.guild_id),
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
        await edit_card(
            github_card("Request cancelled." if cancelled else "This request is unavailable.")
        )
        return True
    guild = interaction.client.get_guild(int(tenant.external_id))
    if guild is None:
        await reply("This request is unavailable.")
        return True
    member = guild.get_member(interaction.user.id)
    if member is None:
        if not deferred:
            # This is the requester's thread card. Keep its edit target when
            # the member lookup needs more than Discord's response window.
            await interaction.response.defer(thinking=False)
            deferred = True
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
    if action in {"approve", "connect", "decline"} and is_person_wait(request):
        await refusal(ValueError(PERSON_WAIT_ERROR))
        return True
    live_agent = await find_agent_by_derived_uuid(
        runtime.anthropic,
        tenant_id=request.tenant_id,
        agent_id=request.agent_id,
        records=runtime.sessionmaker,
    )
    if live_agent is None or live_agent.id != request.ma_agent_id:
        await reply("This agent is unavailable.")
        return True
    managed = live_agent.metadata.get(MA_METADATA_KEY_MANAGED) == "true"
    async with runtime.sessionmaker() as session:
        facts = (
            TargetFacts(is_daimon_managed=managed, is_reachable_in_tenant=False)
            if is_admin
            else await load_target_facts(
                session,
                "github_grant",
                tenant_id=request.tenant_id,
                platform="discord",
                agent_names=(request.agent_name, live_agent.name),
                ma_agent_id=str(live_agent.id),
                default=runtime.deployment_default,
                caller=admin_caller(member),
                is_daimon_managed=managed,
                caller_platform_user_id=str(member.id),
            )
        )
    can_manage = decide_operation("github_grant", is_admin=is_admin, target=facts) == "allow"
    if not can_manage or (action == "connect" and not is_admin):
        await reply("You cannot change this agent's GitHub repos.")
        return True
    if action == "decline":
        try:
            declined = await decline(
                runtime.sessionmaker, tenant_id=request.tenant_id, request=request
            )
        except ValueError as error:
            await refusal(error)
            return True
        await edit_card(github_card("Declined." if declined else "This request is unavailable."))
        if declined:
            await update_requester_card(
                interaction.client,
                runtime,
                request_id,
                text=DECLINED.text,
                can_cancel=DECLINED.can_cancel,
                skip_account_id=principal.account_id,
            )
        return True
    if action == "approve":
        try:
            approved = await approve_connected(
                runtime.sessionmaker,
                tenant_id=request.tenant_id,
                request_id=request_id,
                account_id=principal.account_id,
            )
        except ValueError as error:
            await refusal(error)
            return True
        await edit_card(
            github_card(
                added_text(request.agent_name) if approved else "This request is unavailable."
            )
        )
        if approved:
            await update_requester_card(
                interaction.client,
                runtime,
                request_id,
                text=added_text(request.agent_name),
                can_cancel=False,
                skip_account_id=principal.account_id,
            )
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
        )
    except ValueError as error:
        await refusal(error)
        return True
    if not changed:
        await reply("This request is unavailable.")
        return True
    from daimon.adapters.discord.agent_setup.github_home import connect_button

    await edit_card(github_card(WAITING.text))
    card = await resolve_connect_card(
        runtime.sessionmaker,
        runtime.settings,
        tenant_id=request.tenant_id,
        platform="discord",
        workspace_id=str(interaction.guild_id),
        agent_name=request.agent_name,
        agent_id=request.ma_agent_id,
    )
    await interaction.followup.send(
        view=connect_card(card, controls=card_rows([connect_button(url)])), ephemeral=True
    )
    await update_requester_card(
        interaction.client,
        runtime,
        request_id,
        text=WAITING.text,
        can_cancel=WAITING.can_cancel,
        skip_account_id=principal.account_id,
    )
    return True
