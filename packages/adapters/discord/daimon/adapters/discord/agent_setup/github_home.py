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
from daimon.core.features.staged import github_view_mode, personal_link_enabled
from daimon.core.github_connect_cards import (
    CONNECT_GITHUB_EMOJI,
    repo_count,
)
from daimon.core.github_panel import (
    connect_link,
    may_read_grant_inventory,
    sync_connect_admin,
)
from daimon.core.github_person_decisions import GitHubViewDecision, decide_view
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.roster import RosterAgent
from daimon.core.stores.github_access import list_agent_repos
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
        decision: GitHubViewDecision | None = None,
    ) -> None:
        super().__init__(state, runtime=runtime, allowed_user_id=allowed_user_id)
        self.linked_login = linked_login
        self.decision = decision or decide_view(
            mode="off", role="platform_admin" if state.is_admin else "member"
        )
        container: discord.ui.Container[discord.ui.LayoutView] = discord.ui.Container()
        shown = agent_counts[:HOME_AGENT_LIMIT] if self.decision.show_admin_inventory else ()
        lines = [agent_count_line(agent.name, count) for agent, count in shown]
        if self.decision.show_admin_inventory and len(agent_counts) > HOME_AGENT_LIMIT:
            lines.append(f"and {len(agent_counts) - HOME_AGENT_LIMIT} more")
        container.add_item(
            discord.ui.TextDisplay(
                "\n".join(
                    ["## GitHub", *lines]
                    if lines
                    else ["## GitHub", "No agents here yet."]
                    if self.decision.show_admin_inventory
                    else ["## GitHub"]
                )
            )
        )
        if not self.decision.show_personal_link:
            status = "Personal GitHub access is off here. Ask an admin for help."
        else:
            status = f"Linked as @{linked_login}" if linked_login else "GitHub isn't linked."
        container.add_item(discord.ui.TextDisplay(f"Personal link\n{status}"))
        actions: CardActionRow = CardActionRow()
        if self.decision.show_personal_link:
            personal: discord.ui.Button[GitHubHomeView] = discord.ui.Button(
                label="Connect GitHub",
                style=discord.ButtonStyle.secondary,
            )
            personal.callback = self._on_personal_link  # type: ignore[method-assign]
            actions.add_item(personal)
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
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(self.state.guild_id))
        async with self.runtime.sessionmaker() as session:
            mode = await github_view_mode(session, tenant_id=tenant_id)
        platform_admin = (
            self.state.github_view.show_admin_inventory
            if self.state.github_view is not None
            else self.state.is_admin
        )
        self.state.github_view = decide_view(
            mode=mode, role="platform_admin" if platform_admin else "member"
        )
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
        refused = False
        url: str | None = None
        try:
            async with self.runtime.sessionmaker.begin() as session:
                if await personal_link_enabled(
                    session,
                    tenant_id=tenant_id,
                ):
                    root = self.runtime.settings.mcp.app_root_url
                    if root is None:
                        raise ValueError("GitHub linking is unavailable here.")
                    url = await mint_link(
                        session,
                        tenant_id=tenant_id,
                        account_id=self.state.account_id,
                        platform="discord",
                        platform_user_id=str(interaction.user.id),
                        root_url=str(root),
                    )
                else:
                    if not is_platform_admin(interaction):  # pyright: ignore[reportArgumentType]
                        refused = True
                    else:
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
        if refused:
            await interaction.response.send_message(
                view=notice_card("Ask a server admin to connect GitHub."), ephemeral=True
            )
            return
        assert url is not None
        await interaction.response.send_message(
            view=github_card("Connect GitHub.", controls=connect_controls(url)),
            ephemeral=True,
        )


async def load_home(state: PanelState, *, runtime: DiscordRuntime, user_id: int) -> GitHubHomeView:
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(state.guild_id))
    counts: list[tuple[RosterAgent, int]] = []
    async with runtime.sessionmaker() as session:
        mode = await github_view_mode(session, tenant_id=tenant_id)
        platform_admin = (
            state.github_view.show_admin_inventory
            if state.github_view is not None
            else state.is_admin
        )
        decision = decide_view(mode=mode, role="platform_admin" if platform_admin else "member")
        if decision.show_admin_inventory:
            for agent in state.roster_agents:
                agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.ma_agent_id)
                if not may_read_grant_inventory(manages=state.is_admin):
                    continue
                repos = await list_agent_repos(session, tenant_id=tenant_id, agent_id=agent_id)
                count = sum(repo.status == "active" for repo in repos)
                counts.append((agent, count))
        linked_login = await account_link_status(session, account_id=state.account_id)
    state.github_view = decision
    return GitHubHomeView(
        state,
        runtime=runtime,
        allowed_user_id=user_id,
        agent_counts=tuple(counts),
        linked_login=linked_login,
        decision=decision,
    )
