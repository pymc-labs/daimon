"""Private GitHub entry screen in the Discord setup panel."""

from __future__ import annotations

import uuid

import anthropic
from daimon.adapters.discord.agent_setup.door import refuse_at_setup_door, setup_words_for
from daimon.adapters.discord.agent_setup.github_card_ui import github_card
from daimon.adapters.discord.agent_setup.github_screen import (
    CardActionRow,
)
from daimon.adapters.discord.agent_setup.github_screen import (
    GitHubScreen as PanelViewBase,
)
from daimon.adapters.discord.agent_setup.hydrate import (
    load_roster_state,
    panel_location,
    panel_person,
)
from daimon.adapters.discord.agent_setup.roster_view import RosterView
from daimon.adapters.discord.agent_setup.state import PanelState
from daimon.adapters.discord.card import card_rows, notice_card
from daimon.adapters.discord.checks import is_guild_admin, is_platform_admin
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.admin_actions import DelegatedAction
from daimon.core.agent_ownership import owns_agent
from daimon.core.errors import DaimonError, UserFacingError
from daimon.core.features.staged import personal_link_offered
from daimon.core.github_connect_cards import (
    CONNECT_GITHUB_EMOJI,
    repo_count,
)
from daimon.core.github_panel import (
    connect_link,
    may_read_grant_inventory,
    sync_connect_admin,
)
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.roster import RosterAgent, load_roster
from daimon.core.rule_views import load_rule_viewer
from daimon.core.stores.github_access import list_agent_repos, request_repositories
from daimon.core.stores.github_access_requests import list_asker_requests
from daimon.core.stores.github_links import account_link_status
from daimon.core.stores.github_personal_links import mint_link
from daimon.core.stores.identity import get_or_create_platform_principal
from sqlalchemy.exc import SQLAlchemyError

import discord


def connect_button(url: str) -> discord.ui.Button[discord.ui.View]:
    """The shared Discord link button for private GitHub connection URLs."""
    return discord.ui.Button(
        label="Connect GitHub", emoji=CONNECT_GITHUB_EMOJI, style=discord.ButtonStyle.link, url=url
    )


def connect_controls(url: str) -> list[discord.ui.ActionRow[discord.ui.LayoutView]]:
    """The private connection link as a button row, for the inside of a card."""
    return card_rows([connect_button(url)])


HOME_AGENT_LIMIT = 10


def agent_count_line(agent_name: str, count: int) -> str:
    return f"{agent_name}: {repo_count(count)}" if count else f"{agent_name}: no repos yet"


class GitHubHomeView(PanelViewBase):
    """Every agent with how many repos it has, each with its own [Add repos]."""

    behind_door = False  # `/github home` is open to everyone; Back asks the door itself.

    def __init__(
        self,
        state: PanelState,
        *,
        runtime: DiscordRuntime,
        allowed_user_id: int,
        agent_counts: tuple[tuple[RosterAgent, int], ...] = (),
        linked_login: str | None = None,
        own_waiting_count: int = 0,
        platform_admin: bool,
        setup_open: bool = True,
    ) -> None:
        super().__init__(state, runtime=runtime, allowed_user_id=allowed_user_id)
        self.linked_login = linked_login
        self.platform_admin = platform_admin
        container: discord.ui.Container[discord.ui.LayoutView] = discord.ui.Container()
        shown = agent_counts[:HOME_AGENT_LIMIT]
        lines = [agent_count_line(agent.name, count) for agent, count in shown]
        if len(agent_counts) > HOME_AGENT_LIMIT:
            lines.append(f"and {len(agent_counts) - HOME_AGENT_LIMIT} more")
        container.add_item(
            discord.ui.TextDisplay(
                "\n".join(["## GitHub", *lines] if lines else ["## GitHub", "No agents here yet."])
            )
        )
        status = f"Linked as @{linked_login}" if linked_login else "GitHub isn't linked."
        container.add_item(discord.ui.TextDisplay(f"Personal link\n{status}"))
        actions: CardActionRow = CardActionRow()
        if state.github_link_offered:
            personal: discord.ui.Button[GitHubHomeView] = discord.ui.Button(
                label="Use another GitHub account" if linked_login else "Link GitHub",
                style=discord.ButtonStyle.secondary,
            )
            personal.callback = self._on_personal_link  # type: ignore[method-assign]
            actions.add_item(personal)
        if not state.github_link_offered or self.platform_admin:
            connect: discord.ui.Button[GitHubHomeView] = discord.ui.Button(
                label="Connect repos" if state.github_link_offered else "Connect GitHub",
                style=discord.ButtonStyle.secondary,
            )
            connect.callback = self._on_connect_repos  # type: ignore[method-assign]
            actions.add_item(connect)
        if setup_open:
            back: discord.ui.Button[GitHubHomeView] = discord.ui.Button(
                label="◀ Back", style=discord.ButtonStyle.secondary
            )
            back.callback = self._on_back  # type: ignore[method-assign]
            actions.add_item(back)
        container.add_item(actions)
        self.add_item(container)

    async def _on_back(self, interaction: discord.Interaction) -> None:
        if (
            interaction.guild_id != self.state.guild_id
            or interaction.user.id != self.allowed_user_id
        ):
            await interaction.response.send_message(
                view=notice_card("This panel is private."), ephemeral=True
            )
            return
        if await refuse_at_setup_door(interaction):
            return
        await interaction.response.defer()
        try:
            # This page may list the agent that answers the person; set-up is about the
            # place, with the authority `/agent-setup` itself asks for.
            fresh = await load_roster_state(
                self.runtime,
                interaction,
                tenant_id=derive_tenant_uuid(
                    platform="discord", workspace_id=str(self.state.guild_id)
                ),
                is_admin=await is_guild_admin(interaction, action=DelegatedAction.AGENT_SETTINGS),
            )
        except (
            DaimonError,
            anthropic.APIError,
            discord.HTTPException,
            SQLAlchemyError,
        ) as error:
            await self.say_not_loaded(interaction, error)
            return
        if not self._is_superseded():
            self.state.take_roster(fresh)
        await self.swap_to(
            interaction,
            RosterView(
                self.state,
                runtime=self.runtime,
                allowed_user_id=self.allowed_user_id,
            ),
        )

    async def _on_personal_link(self, interaction: discord.Interaction) -> None:
        if (
            interaction.guild_id != self.state.guild_id
            or interaction.user.id != self.allowed_user_id
        ):
            await interaction.response.send_message(
                view=notice_card("This panel is private."), ephemeral=True
            )
            return
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(self.state.guild_id))
        root = self.runtime.settings.mcp.app_root_url
        if root is None:
            await interaction.response.send_message(
                view=notice_card("GitHub linking is unavailable here."), ephemeral=True
            )
            return
        try:
            async with self.runtime.sessionmaker.begin() as session:
                url = await mint_link(
                    session,
                    tenant_id=tenant_id,
                    account_id=self.state.account_id,
                    platform="discord",
                    platform_user_id=str(interaction.user.id),
                    root_url=str(root),
                )
        except ValueError:
            await interaction.response.send_message(
                view=notice_card("GitHub linking is unavailable here."), ephemeral=True
            )
            return
        link: discord.ui.Button[discord.ui.View] = discord.ui.Button(
            label="Use another GitHub account" if self.linked_login else "Link GitHub",
            style=discord.ButtonStyle.link,
            url=url,
        )
        await interaction.response.send_message(
            view=github_card("Link your GitHub account.", controls=card_rows([link])),
            ephemeral=True,
        )

    async def _on_connect_repos(self, interaction: discord.Interaction) -> None:
        if (
            interaction.guild_id != self.state.guild_id
            or interaction.user.id != self.allowed_user_id
        ):
            await interaction.response.send_message(
                view=notice_card("This panel is private."), ephemeral=True
            )
            return
        if not is_platform_admin(interaction):  # pyright: ignore[reportArgumentType]
            await interaction.response.send_message(
                view=notice_card("Ask a server admin to connect GitHub."), ephemeral=True
            )
            return
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(self.state.guild_id))
        try:
            async with self.runtime.sessionmaker.begin() as session:
                await sync_connect_admin(
                    session,
                    tenant_id=tenant_id,
                    platform="discord",
                    platform_user_id=str(interaction.user.id),
                    is_platform_admin=True,
                )
                url = await connect_link(
                    session,
                    settings=self.runtime.settings,
                    tenant_id=tenant_id,
                    platform="discord",
                    platform_user_id=str(interaction.user.id),
                    verified_tenant_admin=True,
                    workspace_label=interaction.guild.name if interaction.guild else None,
                    requester_label=interaction.user.display_name,
                )
        except ValueError:
            await interaction.response.send_message(
                view=notice_card("GitHub didn't answer. Try again in a minute."),
                ephemeral=True,
            )
            return
        if self.state.github_link_offered:
            link: discord.ui.Button[discord.ui.View] = discord.ui.Button(
                label="Connect repos", style=discord.ButtonStyle.link, url=url
            )
            controls = card_rows([link])
            title = "Connect repos."
        else:
            controls = connect_controls(url)
            title = "Connect GitHub."
        await interaction.response.send_message(
            view=github_card(title, controls=controls), ephemeral=True
        )


async def open_home(
    interaction: discord.Interaction, *, runtime: DiscordRuntime, tenant_id: uuid.UUID
) -> GitHubHomeView:
    """`/github home`: the GitHub page with no set-up panel behind it. Back reads that one."""
    assert interaction.guild_id is not None, "`/github home` is guild-only"
    channel_id, channel_name, thread_id = panel_location(interaction)
    if channel_id is None:
        raise UserFacingError("Run `/agent-setup` in a server channel.")
    async with runtime.sessionmaker.begin() as session:
        principal = await get_or_create_platform_principal(
            session,
            tenant_id=tenant_id,
            platform="discord",
            external_id=str(interaction.user.id),
        )
        offered = await personal_link_offered(session, tenant_id)
    state = PanelState(
        roster=[],
        selected=None,
        account_id=principal.account_id,
        platform_principal_id=principal.id,
        github_link_offered=offered,
        guild_id=interaction.guild_id,
        channel_id=int(channel_id),
        channel_name=channel_name,
        thread_id=thread_id,
        deployment_default=runtime.deployment_default,
    )
    return await load_home(state, interaction, runtime=runtime)


async def load_home(
    state: PanelState, interaction: discord.Interaction, *, runtime: DiscordRuntime
) -> GitHubHomeView:
    """The GitHub page for the person, roles and standing of this very click.

    `state` is the panel the page sits in. Its roster is about set-up, so nothing is listed
    from it. Back leads to set-up, so it is drawn only where the door is open. One read of the
    person decides both, so the list and Back cannot disagree.
    """
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(state.guild_id))
    platform_admin = is_platform_admin(interaction)  # pyright: ignore[reportArgumentType]
    counts: list[tuple[RosterAgent, int]] = []
    async with runtime.sessionmaker() as session:
        person = await panel_person(
            session,
            tenant_id=tenant_id,
            channel_id=str(state.channel_id),
            user=interaction.user,
            is_admin=platform_admin,
        )
        roster = await load_roster(
            session,
            runtime.anthropic,
            tenant_id=tenant_id,
            platform="discord",
            channel_id=str(state.channel_id),
            thread_id=state.thread_id,
            default=runtime.deployment_default,
            viewer=await load_rule_viewer(
                session,
                runtime.anthropic,
                tenant_id=tenant_id,
                channel_id=str(state.channel_id),
                is_admin=platform_admin,
                platform="discord",
                thread_id=state.thread_id,
                default=runtime.deployment_default,
                records=runtime.sessionmaker,
                person=person,
            ),
            records=runtime.sessionmaker,
            person=person,
        )
        for agent in roster.rows:
            agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.ma_agent_id)
            if may_read_grant_inventory(
                manages=platform_admin
                or await owns_agent(
                    session,
                    tenant_id=tenant_id,
                    ma_agent_id=agent.ma_agent_id,
                    account_id=state.account_id,
                )
            ):
                repos = await list_agent_repos(session, tenant_id=tenant_id, agent_id=agent_id)
                count = sum(repo.status == "active" for repo in repos)
            else:
                count = len(
                    (
                        await request_repositories(
                            session, tenant_id=tenant_id, agent_id=agent_id, asker=state.account_id
                        )
                    ).rows
                )
            counts.append((agent, count))
        linked_login = await account_link_status(session, account_id=state.account_id)
        own_waiting = await list_asker_requests(
            session, tenant_id=tenant_id, account_id=state.account_id
        )
    setup_open = person is None or await setup_words_for(interaction, person) is None
    return GitHubHomeView(
        state,
        runtime=runtime,
        allowed_user_id=interaction.user.id,
        agent_counts=tuple(counts),
        linked_login=linked_login,
        own_waiting_count=len(own_waiting),
        platform_admin=platform_admin,
        setup_open=setup_open,
    )
