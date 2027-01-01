"""Gating decorators for slash command handlers.

``require_registered_guild`` verifies the invoking guild is in the workspace
registry (DB check).  ``require_manage_guild`` verifies the invoking
user has live platform authority or a current tenant Daimon admin grant.

Both decorators consume the interaction response on rejection (ephemeral error)
and return early.  The happy path falls through to the wrapped handler, which
calls ``defer()`` as its first action.
"""

from __future__ import annotations

import functools
import uuid
from collections.abc import Callable, Coroutine, Sequence
from dataclasses import dataclass
from typing import Any, Concatenate, ParamSpec, cast

from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.names import server_name
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.admin_actions import DelegatedAction
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.membership_subject import resolve_subject_authority
from daimon.core.native_admins import AdminCaller, is_daimon_admin, is_guild_admin_by_permissions
from daimon.core.stores.tenants import get_tenant
from daimon.core.workspace_admission import AllowedWorkspaces
from sqlalchemy.exc import SQLAlchemyError

import discord
from discord import Interaction
from discord.ext import commands

P = ParamSpec("P")

#: What an unregistered server, and one the allowed list refuses, is told.
NOT_REGISTERED_NOTICE = "This server is not registered. Ask an operator to register it."

_ADMIN_ONLY_MESSAGE = "That action needs a Daimon admin — ask one to do it."

#: A card whose server Daimon no longer serves, or that belongs to another one.
CARD_UNAVAILABLE = "This card is unavailable. Ask again to redo it."

#: Discord's own name for the person a member is sent to when a change needs
#: elevated permission. Copy never says "admin" in the abstract.
ADMIN_NOUN = "a Daimon admin"


def is_member_guild_admin(member: discord.Member, *, guild_owner_id: int | None) -> bool:
    """Return True if the member is a guild admin by Discord-native permissions.

    Checks: guild owner, administrator permission, or manage_guild permission.
    Pure function — no I/O, no DB access.
    """
    return is_guild_admin_by_permissions(
        user_id=member.id,
        owner_id=guild_owner_id,
        administrator=member.guild_permissions.administrator,
        manage_guild=member.guild_permissions.manage_guild,
    )


def member_role_ids(member: discord.Member) -> list[str]:
    """The member's role ids, minus @everyone, which every member holds."""
    return [str(role.id) for role in member.roles if not role.is_default()]


def event_roles(user: discord.User | discord.Member) -> tuple[str, ...] | None:
    """The roles carried by this event, including an explicit empty member list."""
    return tuple(member_role_ids(user)) if isinstance(user, discord.Member) else None


def newest_message(messages: Sequence[discord.Message]) -> discord.Message:
    """The message one person's queued `messages` are admitted as.

    A batch is one turn for who the person is now, so every fact about them (roles,
    standing, admin) is read from this message's author. Newest by id: a replayed message
    can queue out of order.
    """
    return max(messages, key=lambda message: message.id)


def admin_caller(user: discord.User | discord.Member) -> AdminCaller:
    """The user's live native server-admin status."""
    if not isinstance(user, discord.Member):
        return AdminCaller(platform_user_id=str(user.id))
    return AdminCaller(
        platform_user_id=str(user.id),
        is_server_admin=is_member_guild_admin(user, guild_owner_id=user.guild.owner_id),
        role_ids=(*member_role_ids(user), str(user.guild.id)),
    )


def is_platform_admin(interaction: Interaction) -> bool:
    """Discord-native admin check: owner OR manage_guild OR administrator.

    Returns False for DM contexts (user is not a Member).
    """
    user = interaction.user
    if not isinstance(user, discord.Member):
        return False
    guild = interaction.guild
    owner_id = guild.owner_id if guild is not None else None
    return is_member_guild_admin(user, guild_owner_id=owner_id)


async def is_guild_admin(
    interaction: discord.Interaction, *, action: DelegatedAction | None = None
) -> bool:
    """`read_guild_admin`, where a grant that cannot be read never confers authority."""
    try:
        return await read_guild_admin(interaction, action=action)
    except (SQLAlchemyError, ValueError):
        return False


async def read_guild_admin(
    interaction: discord.Interaction, *, action: DelegatedAction | None = None
) -> bool:
    """Daimon authority, re-read from this interaction and uncached tenant grants.

    Raises when the grants cannot be read, for a caller that says so.
    """
    if interaction.guild_id is None or not isinstance(interaction.user, discord.Member):
        return False
    if is_platform_admin(interaction):
        return True
    if not isinstance(action, DelegatedAction):
        return False
    runtime = cast(DiscordRuntime, interaction.client.runtime)  # type: ignore[attr-defined]
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(interaction.guild_id))
    async with runtime.sessionmaker() as session:
        return await is_daimon_admin(
            session,
            tenant_id=tenant_id,
            platform="discord",
            platform_user_id=str(interaction.user.id),
            is_platform_admin=False,
            role_ids=[*member_role_ids(interaction.user), str(interaction.guild_id)],
        )


class PressRefused(Exception):
    """A press on a card that may do nothing; its text is what the presser reads."""


@dataclass(frozen=True)
class CardPresser:
    """Who pressed a card, in the server the card belongs to."""

    user_id: str
    server_id: str
    #: Their admin standing there now, by Discord's own permissions.
    admin: bool
    caller: AdminCaller


async def card_presser(
    interaction: discord.Interaction, runtime: DiscordRuntime, tenant_id: uuid.UUID | None
) -> CardPresser:
    """Who presses a card of `tenant_id`, which the card's own record names and never the press.

    In that server it is what Discord sent with the press. A direct message says nothing of a
    server, so the person's membership is read from Discord now: someone who left, or whose
    membership could not be read, is refused (`PressRefused`). That read can take longer than
    the three seconds Discord gives a press, so acknowledge the press first.
    """
    user = str(interaction.user.id)
    if interaction.guild_id is not None:
        here = str(interaction.guild_id)
        if derive_tenant_uuid(platform="discord", workspace_id=here) != tenant_id:
            raise PressRefused(CARD_UNAVAILABLE)
        return CardPresser(
            user, here, is_platform_admin(interaction), admin_caller(interaction.user)
        )
    async with runtime.sessionmaker() as session:
        tenant = None if tenant_id is None else await get_tenant(session, tenant_id)
    if tenant is None or tenant.archived_at is not None or tenant.platform != "discord":
        raise PressRefused(CARD_UNAVAILABLE)
    subject, admin = await resolve_subject_authority(
        runtime.sessionmaker,
        runtime.turn_deps.membership_resolver,
        tenant_id=tenant.id,
        user_id=user,
        require_fresh=True,
    )
    server = server_name(interaction.client, tenant.external_id) or "the server this card is from"
    if subject.verified_membership is None:
        raise PressRefused(
            f"Daimon could not check that you are in {server}, so nothing was done. "
            "Try again in a minute."
        )
    if not subject.verified_membership:
        raise PressRefused(f"You are no longer in {server}, so you can't use this card.")
    caller = AdminCaller(
        platform_user_id=user,
        is_server_admin=admin,
        role_ids=(*subject.role_ids, tenant.external_id),
    )
    return CardPresser(user, tenant.external_id, admin, caller)


async def refuse_if_not_admin(
    interaction: discord.Interaction, *, action: DelegatedAction | None = None
) -> bool:
    """Click-time admin re-check for a callback whose blast radius exceeds the clicker's own agent.

    Returns True when the caller must return immediately (the action is
    refused); False when it may proceed.

    Whatever admin state a view was rendered with is a hint — every interaction
    rebuilds the view with a fresh timeout, so a member who was an admin when
    the panel opened may not be one now. This is the boundary, and it reads the
    live interaction rather than anything the view carried.

    Call it before any ``defer()`` or response in the callback, so the refusal
    owns the interaction's first response.
    """
    if await is_guild_admin(interaction, action=action):
        return False
    if interaction.response.is_done():
        await interaction.followup.send(view=notice_card(_ADMIN_ONLY_MESSAGE), ephemeral=True)
    else:
        await interaction.response.send_message(
            view=notice_card(_ADMIN_ONLY_MESSAGE), ephemeral=True
        )
    return True


async def resolve_tenant_for_interaction(
    bot: commands.Bot,
    interaction: Interaction[commands.Bot],
    *,
    include_archived: bool = False,
) -> uuid.UUID | None:
    """Resolve the tenant_id owning the interaction's guild, per-interaction.

    Returns None for a DM context (no guild_id) or an unprovisioned guild. An archived
    guild that the list of allowed servers refuses counts as unprovisioned, so it
    gets the words an unregistered server gets; `include_archived` is for the commands
    about a person's own data (`/privacy`), which stay available. An archived guild that
    the list allows (or no list is set) is brought back by the next start, mention or join,
    and meanwhile answers as before.
    The runtime no longer carries a boot-time tenant_id; each
    interaction resolves its own guild's tenant.
    """
    if interaction.guild_id is None:
        return None
    runtime = cast(DiscordRuntime, bot.runtime)  # type: ignore[attr-defined]  # DaimonBot.runtime not on Bot type
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(interaction.guild_id))
    async with runtime.sessionmaker() as session:
        row = await get_tenant(session, tenant_id)
    if row is None:
        return None
    if not include_archived and AllowedWorkspaces.of(runtime.settings).refuses_row(
        "discord", str(interaction.guild_id), row
    ):
        return None
    return tenant_id


def require_registered_guild(  # noqa: UP047  -- ParamSpec used for decorator generics; PEP 695 syntax not adopted here
    func: Callable[Concatenate[Any, Interaction[commands.Bot], P], Coroutine[Any, Any, None]],
) -> Callable[Concatenate[Any, Interaction[commands.Bot], P], Coroutine[Any, Any, None]]:
    """Reject interaction if the guild is not in the tenants table, or is archived and
    refused by the list of allowed servers."""

    @functools.wraps(func)
    async def wrapper(
        self: Any,  # noqa: ANN401
        interaction: Interaction[commands.Bot],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> None:
        if interaction.guild_id is None:
            await interaction.response.send_message(
                view=notice_card("This command is only available in a server."),
                ephemeral=True,
            )
            return
        tenant_id = await resolve_tenant_for_interaction(interaction.client, interaction)
        if tenant_id is None:
            await interaction.response.send_message(
                view=notice_card(NOT_REGISTERED_NOTICE),
                ephemeral=True,
            )
            return
        await func(self, interaction, *args, **kwargs)

    wrapper.registered_guild_gate = True  # type: ignore[attr-defined]  # read by a test
    return wrapper


def require_registered_guild_or_dm(  # noqa: UP047  -- ParamSpec used for decorator generics; PEP 695 syntax not adopted here
    func: Callable[Concatenate[Any, Interaction[commands.Bot], P], Coroutine[Any, Any, None]],
) -> Callable[Concatenate[Any, Interaction[commands.Bot], P], Coroutine[Any, Any, None]]:
    """`require_registered_guild`, letting a direct message through.

    A DM has no guild to register; the handler finds its own conversation.
    """
    guarded = require_registered_guild(func)

    @functools.wraps(func)
    async def wrapper(
        self: Any,  # noqa: ANN401
        interaction: Interaction[commands.Bot],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> None:
        if interaction.guild_id is None:
            await func(self, interaction, *args, **kwargs)
            return
        await guarded(self, interaction, *args, **kwargs)

    wrapper.registered_guild_gate = True  # type: ignore[attr-defined]  # read by a test
    return wrapper


def require_manage_guild(  # noqa: UP047  -- ParamSpec used for decorator generics; PEP 695 syntax not adopted here
    func: Callable[Concatenate[Any, Interaction[commands.Bot], P], Coroutine[Any, Any, None]],
) -> Callable[Concatenate[Any, Interaction[commands.Bot], P], Coroutine[Any, Any, None]]:
    """Reject interaction unless the caller has live Daimon admin authority.

    Reads current platform permissions and uncached tenant grants.
    Rejects plain Users (DM context) with the same ephemeral message.
    """

    @functools.wraps(func)
    async def wrapper(
        self: Any,  # noqa: ANN401
        interaction: Interaction[commands.Bot],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> None:
        if not await is_guild_admin(interaction, action=DelegatedAction.ROUTINES):
            await interaction.response.send_message(
                view=notice_card(
                    "🛡️ Viewing scheduled routines needs a Daimon admin. "
                    "Ask one: “Please open `/routines` to review this server’s scheduled routines.”"
                ),
                ephemeral=True,
            )
            return
        await func(self, interaction, *args, **kwargs)

    return wrapper


async def is_member_daimon_admin(
    member: discord.Member,
    *,
    runtime: DiscordRuntime,
    action: DelegatedAction | None = None,
) -> bool:
    """Current member permissions/roles plus fresh tenant delegation."""
    if is_member_guild_admin(member, guild_owner_id=member.guild.owner_id):
        return True
    if not isinstance(action, DelegatedAction):
        return False
    async with runtime.sessionmaker() as session:
        return await is_daimon_admin(
            session,
            tenant_id=derive_tenant_uuid(platform="discord", workspace_id=str(member.guild.id)),
            platform="discord",
            platform_user_id=str(member.id),
            is_platform_admin=is_member_guild_admin(member, guild_owner_id=member.guild.owner_id),
            role_ids=[*member_role_ids(member), str(member.guild.id)],
        )


async def refuse_if_not_platform_admin(interaction: discord.Interaction) -> bool:
    """Money controls must never consume the delegated Daimon admin check."""
    if is_platform_admin(interaction):
        return False
    card = notice_card("That action needs Manage Server — ask a platform admin to do it.")
    if interaction.response.is_done():
        await interaction.followup.send(view=card, ephemeral=True)
    else:
        await interaction.response.send_message(view=card, ephemeral=True)
    return True
