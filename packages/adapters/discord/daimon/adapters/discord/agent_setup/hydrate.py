"""Every read the setup panel makes, out of the views and out of the Cog.

The screens are pure renderers over `PanelState`; this module is the shell that
fills that state in. It also fixes what is paid for up front: the roster screen
buys one MA listing, one config resolution, the cascade and — inside a thread —
one binding read. A key list, a repo binding and the per-agent MA retrieve are
bought only when a reader opens Details on one agent.

Nothing here resolves a credential. `github_facts` reads two booleans off the
deployment's settings so `daimon.core.agent_details` can describe repo access
while remaining unable to touch a token.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence

from daimon.adapters.discord.agent_setup.scope_default import (
    list_guild_propagations,
    resolve_account_display,
)
from daimon.adapters.discord.agent_setup.state import (
    DenyingRole,
    PanelState,
    ThreadContext,
    WebhookBlock,
)
from daimon.adapters.discord.checks import event_roles
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core import channel_backend
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.agent_details import AgentDetails, GitHubDeploymentFacts, load_agent_details
from daimon.core.agent_identity import (
    identity_enabled_for,
    is_builtin_agent,
    resolve_agent_identity,
)
from daimon.core.agent_ownership import owns_agent
from daimon.core.answering_map import AnsweringMap, load_answering_map
from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED
from daimon.core.defaults.provisioning import derive_guild_account_uuid
from daimon.core.errors import UserFacingError
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.model_switch import read_picker
from daimon.core.roster import RosterAgent, load_roster
from daimon.core.rule_views import RuleViewer, load_rule_viewer
from daimon.core.scope import ChannelConfigRow
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.answering import resolve_asking_person
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.thread_agent_bindings import answers_here, get_binding
from daimon.core.web_links import links_at, panel_links
from daimon.core.who_answers import Person
from sqlalchemy.ext.asyncio import AsyncSession

import discord

# `resolve_account_display` renders a resolved Discord principal as a mention
# and anything else as "account <8 hex>". Only the first names a person the
# reader can recognise, and the shared guild stamp never resolves to one, so the
# mention prefix separates an attribution worth showing from noise.
_MENTION_PREFIX = "<@"

# The bot permissions Daimon asks for at install, Manage Webhooks included.
# Re-authorizing with this set restores webhooks without dropping anything else.
BOT_INSTALL_PERMISSIONS = 326954503232

# Channels an admin's panel checks for an overwrite that denies Manage Webhooks.
WEBHOOK_CHECK_LIMIT = 10


def reauthorize_url(*, application_id: int, guild_id: int) -> str:
    """The OAuth link that re-adds the bot to one server with its full permission set."""
    return (
        "https://discord.com/oauth2/authorize"
        f"?client_id={application_id}&permissions={BOT_INSTALL_PERMISSIONS}"
        f"&scope=bot+applications.commands&guild_id={guild_id}&disable_guild_select=true"
    )


def _identity_guild(
    runtime: DiscordRuntime, interaction: discord.Interaction, *, is_admin: bool
) -> discord.Guild | None:
    """The guild an admin's webhook note is about, or None when there is no note.

    Only an admin can fix a webhook permission, so nobody else is told, and a
    server with identity off posts through no webhook.
    """
    guild = interaction.guild
    if not is_admin or guild is None:
        return None
    if not identity_enabled_for(runtime.settings, "discord", guild.id):
        return None
    return guild


def webhook_fix_url(
    runtime: DiscordRuntime, interaction: discord.Interaction, *, is_admin: bool
) -> str | None:
    """The re-authorize link for an admin whose server withholds Manage Webhooks.

    Agent identity posts through a channel webhook; without Manage Webhooks every
    answer falls back to the bot account.
    """
    guild = _identity_guild(runtime, interaction, is_admin=is_admin)
    if guild is None:
        return None
    permissions = guild.me.guild_permissions
    if permissions.manage_webhooks or permissions.administrator:
        return None
    return reauthorize_url(application_id=interaction.application_id, guild_id=guild.id)


def _overwrite_check_guild(
    runtime: DiscordRuntime, interaction: discord.Interaction, *, is_admin: bool
) -> discord.Guild | None:
    """The guild whose channel overwrites are worth checking, or None.

    Only when the server grants Manage Webhooks: without the grant the
    re-authorize link is the fix, and Administrator ignores every overwrite.
    """
    guild = _identity_guild(runtime, interaction, is_admin=is_admin)
    if guild is None:
        return None
    permissions = guild.me.guild_permissions
    if not permissions.manage_webhooks or permissions.administrator:
        return None
    return guild


def answering_channel_ids(
    channel_id: str, channel_rows: Sequence[ChannelConfigRow], policy: TenantAccessPolicy
) -> list[str]:
    """Where this server's agents answer, the panel's own channel first.

    The panel's channel, then every channel with a setting of its own, then
    every channel an agent rule names. Ids may repeat or name a thread.
    """
    rule_ids = {raw for rule in policy.agent_rules.values() for raw in rule.runs_in or ()}
    return [
        channel_id,
        *sorted(row.channel_id for row in channel_rows),
        *sorted(rule_ids),
    ]


def _webhook_channel(
    guild: discord.Guild, raw_id: str
) -> discord.TextChannel | discord.ForumChannel | None:
    """The channel whose webhook a post to `raw_id` would use, if it can have one.

    A thread posts through its parent's webhook. Voice and stage chats never
    use a webhook, so their permissions say nothing about identity.
    """
    try:
        channel = guild.get_channel_or_thread(int(raw_id))
    except ValueError:
        return None
    if isinstance(channel, discord.Thread):
        channel = channel.parent
    if isinstance(channel, discord.TextChannel | discord.ForumChannel):
        return channel
    return None


def _role_position(guild: discord.Guild, role_id: int) -> int:
    role = guild.get_role(role_id)
    return role.position if role is not None else -1


def _webhook_denial(
    channel: discord.TextChannel | discord.ForumChannel, me: discord.Member
) -> WebhookBlock | None:
    """The overwrite that takes Manage Webhooks from Daimon in `channel`.

    Discord applies @everyone, then every role's denies, then every role's
    allows, then the member entry, so a role allow beats a role deny and a
    member allow beats everything. None when no overwrite explains the loss.

    Roles are read from the member's raw role ids, as `permissions_for` reads
    them: `me.roles` drops a role missing from the cache, but its overwrite
    still applies.
    """
    member = channel.overwrites_for(me).manage_webhooks
    if member is not None:
        return None if member else WebhookBlock(channel_name=channel.name, denied_by="member")
    guild = channel.guild
    role_ids = [rid for rid in me._roles if rid != guild.id]  # pyright: ignore[reportPrivateUsage]  # no public raw-id path
    settings = [
        (rid, guild.get_role(rid), channel.overwrites_for(discord.Object(rid)).manage_webhooks)
        for rid in role_ids
    ]
    if any(allowed for _, _, allowed in settings):
        return None
    # Highest cached role first; a role missing from the cache sorts last.
    denying = sorted(
        (
            DenyingRole(id=rid, name=role.name if role is not None else None)
            for rid, role, allowed in settings
            if allowed is False
        ),
        key=lambda denied: _role_position(guild, denied.id),
        reverse=True,
    )
    if denying:
        return WebhookBlock(channel_name=channel.name, denied_by="roles", roles=tuple(denying))
    if channel.overwrites_for(guild.default_role).manage_webhooks is False:
        return WebhookBlock(channel_name=channel.name, denied_by="@everyone")
    return None


def webhook_blocks(guild: discord.Guild, channel_ids: Sequence[str]) -> tuple[WebhookBlock, ...]:
    """The channels, of the first ten in `channel_ids`, whose overwrites deny webhooks.

    `permissions_for` reads the cached overwrites, so this makes no API call.
    A channel Daimon cannot see is left out: agents don't answer there at all.
    A cached webhook can still post after the permission is denied, so a block
    means new agent posts there may fall back, not that every one does.
    """
    me = guild.me
    channels: dict[int, discord.TextChannel | discord.ForumChannel] = {}
    for raw_id in channel_ids:
        channel = _webhook_channel(guild, raw_id)
        if channel is not None:
            channels.setdefault(channel.id, channel)
        if len(channels) == WEBHOOK_CHECK_LIMIT:
            break
    blocks: list[WebhookBlock] = []
    for channel in channels.values():
        permissions = channel.permissions_for(me)
        if permissions.manage_webhooks or not permissions.view_channel:
            continue
        block = _webhook_denial(channel, me)
        if block is not None:
            blocks.append(block)
    return tuple(blocks)


def github_facts(runtime: DiscordRuntime) -> GitHubDeploymentFacts:
    """The two GitHub facts a repo's access state is derived from.

    The App counts as configured only with both halves of its identity present;
    an app id without a private key mints nothing.
    """
    return GitHubDeploymentFacts(
        app_configured=runtime.settings.github_app.app_id is not None
        and runtime.settings.github_app.private_key is not None,
    )


def public_mcp_url(runtime: DiscordRuntime) -> str | None:
    """This deployment's own MCP server URL, so Details can leave it out."""
    if runtime.settings.mcp.public_url is None:
        return None
    return str(runtime.settings.mcp.public_url)


def _tenant_id(state: PanelState) -> uuid.UUID:
    """The tenant the open panel belongs to, from the guild it was opened in.

    The id is derived rather than carried because it is a pure function of the
    guild, and the Cog already proved the row exists before building the state.
    """
    return derive_tenant_uuid(platform="discord", workspace_id=str(state.guild_id))


def _channel_label(state: PanelState) -> str | None:
    """`#channel` for the routing sentences, or None when the name is unknown."""
    if not state.channel_name:
        return None
    return f"#{state.channel_name}"


def panel_location(
    interaction: discord.Interaction,
) -> tuple[str | None, str | None, str | None]:
    """The interaction's (channel id, channel name, thread id).

    Inside a thread the panel is about the parent channel — that is where a
    mention lands for everyone not in the thread — so the parent comes back as
    the channel and the thread rides alongside it.
    """
    channel = interaction.channel
    thread_id: str | None = None
    if isinstance(channel, discord.Thread):
        thread_id = str(channel.id)
        channel = channel.parent
    if not isinstance(channel, discord.abc.GuildChannel | discord.Thread):
        return None, None, thread_id
    return str(channel.id), channel.name, thread_id


async def panel_person(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel_id: str | None,
    user: discord.User | discord.Member,
    is_admin: bool,
) -> Person | None:
    """Who a member's panel is about, from the roles on this very click.

    A member is shown the agent that answers them, which for someone from outside the
    team is their Space's agent and not the room's. An admin sets up the room, so their
    panel has no person and stays about the agent the room answers with.
    """
    if is_admin:
        return None
    return (
        await resolve_asking_person(
            session,
            tenant_id=tenant_id,
            platform="discord",
            channel_id=channel_id,
            user_id=str(user.id),
            event_role_ids=event_roles(user),
        )
    ).person


async def load_roster_state(
    runtime: DiscordRuntime,
    interaction: discord.Interaction,
    *,
    tenant_id: uuid.UUID,
    is_admin: bool,
    github_link_offered: bool | None = None,
) -> PanelState:
    """Everything the roster screen renders, in one session.

    It is about the place, not the person: whoever gets here sets up what the room answers
    with. The GitHub page lists the person's own agents (`github_home.load_home`).

    The selection starts on the thread's setup target when the panel was opened
    in a live setup conversation and that target is still on the roster, and on
    whichever agent answers here otherwise — so the primary action already
    points somewhere sensible before the reader touches anything.
    """
    assert interaction.guild_id is not None, "the setup panel is guild-only"
    channel_id, channel_name, thread_id = panel_location(interaction)
    if channel_id is None:
        raise UserFacingError("Run `/agent-setup` in a server channel.")

    async with runtime.sessionmaker() as session:
        if github_link_offered is None:
            from daimon.core.features.staged import personal_link_offered

            github_link_offered = await personal_link_offered(session, tenant_id)
        principal = await get_or_create_platform_principal(
            session,
            tenant_id=tenant_id,
            platform="discord",
            external_id=str(interaction.user.id),
        )
        await session.commit()
        roster = await load_roster(
            session,
            runtime.anthropic,
            tenant_id=tenant_id,
            platform="discord",
            channel_id=channel_id,
            thread_id=thread_id,
            default=runtime.deployment_default,
            viewer=await load_rule_viewer(
                session,
                runtime.anthropic,
                tenant_id=tenant_id,
                channel_id=channel_id,
                is_admin=is_admin,
                platform="discord",
                thread_id=thread_id,
                default=runtime.deployment_default,
                records=runtime.sessionmaker,
            ),
            records=runtime.sessionmaker,
        )
        cascade = await list_guild_propagations(session, tenant_id=tenant_id)
        overwrite_guild = _overwrite_check_guild(runtime, interaction, is_admin=is_admin)
        blocks = (
            webhook_blocks(
                overwrite_guild,
                answering_channel_ids(
                    channel_id,
                    cascade[1],
                    await load_access_policy(session, tenant_id=tenant_id),
                ),
            )
            if overwrite_guild is not None
            else ()
        )
        binding = (
            await get_binding(
                session,
                tenant_id=tenant_id,
                platform="discord",
                parent_channel_id=channel_id,
                thread_id=thread_id,
            )
            if thread_id is not None
            else None
        )

    thread_context: ThreadContext | None = None
    selected = roster.answering
    if (
        thread_id is not None
        and answers_here(binding, thread_id)
        and binding is not None
        and binding.kind != "web"
    ):
        thread_context = ThreadContext(
            kind=binding.kind,
            responder_name=binding.responder_name,
            target_name=binding.configuration_target_name,
        )
        target = next(
            (row for row in roster.rows if row.name == binding.configuration_target_name), None
        )
        if target is not None:
            selected = target

    state = PanelState(
        roster=[],
        selected=None,
        account_id=principal.account_id,
        platform_principal_id=principal.id,
        guild_account_id=derive_guild_account_uuid(tenant_id),
        default_mcp_url=public_mcp_url(runtime),
        is_admin=is_admin,
        github_link_offered=github_link_offered,
        can_manage_github_agents=is_admin,
        guild_id=interaction.guild_id,
        channel_id=int(channel_id),
        channel_name=channel_name,
        cascade_view=cascade,
        deployment_default=runtime.deployment_default,
        roster_agents=roster.rows,
        answering=roster.answering,
        selected_agent=selected,
        thread_context=thread_context,
        thread_id=thread_id,
        webhook_fix_url=webhook_fix_url(runtime, interaction, is_admin=is_admin),
        webhook_blocks=blocks,
    )
    state.attributions = await resolve_attributions(runtime, state=state, agents=roster.rows)
    return state


async def load_details_for(
    runtime: DiscordRuntime, *, state: PanelState, agent: RosterAgent
) -> AgentDetails:
    """Read one agent's whole readable state, as of right now.

    Details is read fresh on every open rather than cached on the panel: the
    reader is being shown claims about keys, a repo and routing, and a claim
    that was true when the panel opened is not the same as a claim that is true.
    """
    async with runtime.sessionmaker() as session:
        details = await load_agent_details(
            session,
            runtime.anthropic,
            tenant_id=_tenant_id(state),
            ma_agent_id=agent.ma_agent_id,
            platform="discord",
            channel_id=str(state.channel_id),
            thread_id=state.thread_id,
            deployment_default=state.deployment_default,
            github=github_facts(runtime),
            public_mcp_url=public_mcp_url(runtime),
            is_admin=state.is_admin,
            asker=state.account_id,
            channel_label=_channel_label(state),
            web=await links_at(
                runtime.sessionmaker,
                runtime.settings,
                FeaturePlace.of(
                    _tenant_id(state),
                    "discord",
                    str(state.channel_id),
                    state.thread_id,
                    agent_id=agent.ma_agent_id,
                ),
                panel_links(runtime.settings.web, _tenant_id(state), admin=state.is_admin),
            ),
            records=runtime.sessionmaker,
        )
        state.avatar_urls[agent.name] = None
        if not state.is_admin:
            await _record_ownership(session, state=state, agent=agent)
        if identity_enabled_for(
            runtime.settings, "discord", state.guild_id
        ) and not is_builtin_agent(
            name=details.name,
            metadata={MA_METADATA_KEY_MANAGED: "true"} if details.daimon_managed else None,
            default_agent_name=runtime.deployment_default.agent_name,
        ):
            identity = await resolve_agent_identity(
                session,
                tenant_id=_tenant_id(state),
                agent_name=agent.name,
                is_builtin=False,
                public_base_url=runtime.settings.mcp.app_root_url,
                enabled=True,
                background_sessionmaker=runtime.sessionmaker,
            )
            state.avatar_urls[agent.name] = identity.avatar_url
    state.model_picker, state.model_query = None, ""
    if state.is_admin or agent.ma_agent_id in state.owned_agent_ids:
        state.model_picker = await read_picker(
            channel_backend.make_backend_service(
                runtime.sessionmaker,
                runtime.settings.turn,
                capture_source=channel_backend.NO_CAPTURE,
                deployment=runtime.settings,
            ),
            client=runtime.anthropic,
            session_factory=runtime.sessionmaker,
            tenant_id=_tenant_id(state),
            agent_name=agent.name,
        )
    return details


async def _record_ownership(
    session: AsyncSession, *, state: PanelState, agent: RosterAgent
) -> None:
    """Note whether the panel's user owns `agent`, for the buttons only an owner is shown.

    Display only: every click that acts on the answer reads ownership again.
    """
    if await owns_agent(
        session,
        tenant_id=_tenant_id(state),
        ma_agent_id=agent.ma_agent_id,
        account_id=state.account_id,
    ):
        state.owned_agent_ids.add(agent.ma_agent_id)
    else:
        state.owned_agent_ids.discard(agent.ma_agent_id)


async def load_answering_map_for(runtime: DiscordRuntime, *, state: PanelState) -> AnsweringMap:
    """Read every tier of this install's routing, plus its setup conversations.

    A non-admin sees only their side of every isolated channel's line.
    """
    async with runtime.sessionmaker() as session:
        return await load_answering_map(
            session,
            tenant_id=_tenant_id(state),
            platform="discord",
            default=state.deployment_default,
            viewer=await panel_viewer(session, runtime, state=state),
        )


async def panel_viewer(
    session: AsyncSession, runtime: DiscordRuntime, *, state: PanelState
) -> RuleViewer | None:
    """What this panel's reader sees of isolated channels; None for admins."""
    return await load_rule_viewer(
        session,
        runtime.anthropic,
        tenant_id=_tenant_id(state),
        channel_id=str(state.channel_id) if state.channel_id else None,
        is_admin=state.is_admin,
        platform="discord",
        thread_id=str(state.thread_id) if state.thread_id else None,
        default=runtime.deployment_default,
        records=runtime.sessionmaker,
    )


async def resolve_attributions(
    runtime: DiscordRuntime, *, state: PanelState, agents: Sequence[RosterAgent]
) -> dict[str, str]:
    """Map ma_agent_id to a Discord mention, for the creators that resolve to one.

    An agent stamped with the shared guild account was created on behalf of the
    server rather than by a person, and inventing a name for it would be worse
    than saying nothing — so it is skipped, as is any account with no Discord
    principal behind it. Each distinct account is looked up once, however many
    agents it made.
    """
    by_account: dict[uuid.UUID, list[str]] = {}
    for agent in agents:
        account_id = agent.created_by_account_id
        if account_id is None or account_id == state.guild_account_id:
            continue
        by_account.setdefault(account_id, []).append(agent.ma_agent_id)
    if not by_account:
        return {}
    resolved: dict[str, str] = {}
    async with runtime.sessionmaker() as session:
        for account_id, ma_agent_ids in by_account.items():
            display = await resolve_account_display(session, account_id=account_id)
            if not display.startswith(_MENTION_PREFIX):
                continue
            for ma_agent_id in ma_agent_ids:
                resolved[ma_agent_id] = display
    return resolved
