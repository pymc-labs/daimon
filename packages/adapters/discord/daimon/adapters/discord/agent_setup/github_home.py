"""Private GitHub entry screen in the Discord setup panel."""

from __future__ import annotations

from daimon.adapters.discord.agent_setup.github_card_ui import github_card
from daimon.adapters.discord.agent_setup.github_screen import (
    CardActionRow,
)
from daimon.adapters.discord.agent_setup.github_screen import (
    GitHubScreen as PanelViewBase,
)
from daimon.adapters.discord.agent_setup.roster_view import RosterView
from daimon.adapters.discord.agent_setup.state import PanelState
from daimon.adapters.discord.card import card_rows, notice_card
from daimon.adapters.discord.checks import is_platform_admin
from daimon.adapters.discord.runtime import DiscordRuntime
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


async def load_home(
    state: PanelState, *, runtime: DiscordRuntime, user_id: int, platform_admin: bool
) -> GitHubHomeView:
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(state.guild_id))
    counts: list[tuple[RosterAgent, int]] = []
    async with runtime.sessionmaker() as session:
        agents = state.roster_agents
        if state.is_admin != platform_admin:
            # A setup admin can have a wider roster than the GitHub page allows;
            # a member promoted since opening the panel needs the full roster.
            viewer = (
                None
                if platform_admin
                else await load_rule_viewer(
                    session,
                    runtime.anthropic,
                    tenant_id=tenant_id,
                    channel_id=str(state.channel_id),
                    is_admin=False,
                    platform="discord",
                    thread_id=state.thread_id,
                    default=state.deployment_default,
                    records=runtime.sessionmaker,
                )
            )
            agents = (
                await load_roster(
                    session,
                    runtime.anthropic,
                    tenant_id=tenant_id,
                    platform="discord",
                    channel_id=str(state.channel_id),
                    thread_id=state.thread_id,
                    default=state.deployment_default,
                    viewer=viewer,
                    records=runtime.sessionmaker,
                )
            ).rows
        for agent in agents:
            agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.ma_agent_id)
            if may_read_grant_inventory(
                manages=platform_admin or agent.ma_agent_id in state.owned_agent_ids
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
    return GitHubHomeView(
        state,
        runtime=runtime,
        allowed_user_id=user_id,
        agent_counts=tuple(counts),
        linked_login=linked_login,
        own_waiting_count=len(own_waiting),
        platform_admin=platform_admin,
    )
