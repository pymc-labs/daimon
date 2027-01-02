"""Permissions: who can read this channel and who can post there.

Reached from Who answers where, by server admins only. Shows the rule of the
channel the panel was opened in (a thread's parent) and the agents kept to
it, and changes either side, keeps it to a copy of the agent answering there,
or releases its agents. Every change re-checks Manage Server live; the rules
live in `daimon.core.channel_rules`.
"""

from __future__ import annotations

import functools
import uuid
from collections.abc import Awaitable, Callable, Mapping
from typing import Final

import structlog
from daimon.adapters.discord.agent_setup.navigation import PanelViewBase
from daimon.adapters.discord.agent_setup.state import PanelState
from daimon.adapters.discord.checks import refuse_if_not_admin
from daimon.adapters.discord.layout import hairline, header
from daimon.adapters.discord.origin import interaction_origin
from daimon.adapters.discord.outsiders import channel_outsiders
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.access_policy import ChannelReaders, ChannelWriters
from daimon.core.admin_actions import DelegatedAction
from daimon.core.audience_facts import is_client_name
from daimon.core.authz import build_subject
from daimon.core.channel_rules import (
    READERS_LABELS,
    WRITERS_LABELS,
    ChannelRuleRefused,
    ChannelRuleStatus,
    as_readers,
    as_writers,
    channel_rule_status,
    rule_failure_message,
    set_channel_rule,
)
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.outsiders import INTERNAL_ROLES_HINT, OutsiderVisibility
from daimon.core.panel_audit import record_panel_write
from daimon.core.permissions import is_team_room
from daimon.core.platform_words import inside_meaning
from daimon.core.stores.access_policy import (
    PolicyMovedOn,
    load_access_policy,
    load_access_policy_to_change,
    lock_access_policy,
    policy_write_transaction,
    set_access_policy,
)
from daimon.core.team_rooms import TeamRoomRefused, TeamRoomTarget, set_team_room

import discord

log = structlog.get_logger()

PERMISSIONS_LABEL: Final = "Permissions"
COPY_LABEL: Final = "Keep it to a copy"
RELEASE_LABEL: Final = "Release its agents"
BACK_LABEL: Final = "◀ Back"
TEAM_CHANNEL_LABEL: Final = "Count everyone here as team"
TEAM_CHANNEL_OFF_LABEL: Final = "Stop counting everyone as team"
TEAM_CHANNEL_NOTE: Final = (
    f"-# **{TEAM_CHANNEL_LABEL}**: people who can view this channel and have no internal "
    "role count as your team here, so Daimon works here as in any team channel. Only in "
    "this channel: not in their DMs, in other channels or in a private thread."
)
EXPLAINER: Final = (
    f"-# **Who can read it**: anyone; only this channel ({inside_meaning('discord')}); "
    "or only its own agents, so also only agents kept here "
    "run and show here, and nowhere else. Its default agent becomes one; "
    f"**{COPY_LABEL}** makes one from the agent answering now.\n"
    "-# **Who can post**: anyone; only its own agents; or nobody, daimon included."
)
RELEASE_NOTE: Final = (
    f"-# **{RELEASE_LABEL}** drops the rules keeping its agents here, so they can run "
    "elsewhere, bringing what they remembered here."
)

_Callback = Callable[[discord.Interaction], Awaitable[None]]


def build_permissions_container(
    *, channel_name: str | None, status: ChannelRuleStatus, notice: str | None
) -> discord.ui.Container[discord.ui.LayoutView]:
    """The permissions card. Pure — no I/O."""
    label = f"#{channel_name}" if channel_name else "This channel"
    line = f"{label}\n-# {status.line}"
    container: discord.ui.Container[discord.ui.LayoutView] = discord.ui.Container()
    container.add_item(header(PERMISSIONS_LABEL))
    container.add_item(discord.ui.TextDisplay(line if notice is None else f"{line}\n{notice}"))
    container.add_item(hairline())
    container.add_item(discord.ui.TextDisplay(EXPLAINER))
    if status.agents and status.rule.readers != "own":
        container.add_item(discord.ui.TextDisplay(RELEASE_NOTE))
    return container


def _select[T: str](
    placeholder: str, labels: Mapping[T, str], current: T
) -> discord.ui.Select[discord.ui.LayoutView]:
    return discord.ui.Select(
        placeholder=placeholder,
        options=[
            discord.SelectOption(
                label=f"{placeholder}: {label}", value=value, default=value == current
            )
            for value, label in labels.items()
        ],
    )


def _tenant_id(state: PanelState) -> uuid.UUID:
    return derive_tenant_uuid(platform="discord", workspace_id=str(state.guild_id))


async def load_rule_status(runtime: DiscordRuntime, *, state: PanelState) -> ChannelRuleStatus:
    async with runtime.sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=_tenant_id(state))
    return channel_rule_status(policy, str(state.channel_id))


class PermissionsView(PanelViewBase):
    """This channel's rule, with the controls that change it."""

    def __init__(
        self,
        state: PanelState,
        *,
        runtime: DiscordRuntime,
        allowed_user_id: int,
        status: ChannelRuleStatus,
        notice: str | None = None,
        visibility: OutsiderVisibility | None = None,
        internal_role_ids: tuple[str, ...] = (),
        team_role_ids: tuple[str, ...] = (),
        can_be_team_channel: bool = False,
        team_room: bool = False,
    ) -> None:
        super().__init__(state, runtime=runtime, allowed_user_id=allowed_user_id)
        container = build_permissions_container(
            channel_name=state.channel_name, status=status, notice=notice
        )
        visibility = visibility or OutsiderVisibility()
        lines = visibility.lines(readers=status.rule.readers)
        if lines:
            container.add_item(discord.ui.TextDisplay("\n".join(lines)))
        self.readers_select = _select("Who can read it", READERS_LABELS, status.rule.readers)
        self.readers_select.callback = self._on_readers  # type: ignore[method-assign]  # per-instance callback
        self.writers_select = _select("Who can post", WRITERS_LABELS, status.rule.writers)
        self.writers_select.callback = self._on_writers  # type: ignore[method-assign]  # per-instance callback
        for select in (self.readers_select, self.writers_select):
            select_row: discord.ui.ActionRow[discord.ui.LayoutView] = discord.ui.ActionRow()
            select_row.add_item(select)
            container.add_item(select_row)
        row: discord.ui.ActionRow[discord.ui.LayoutView] = discord.ui.ActionRow()
        buttons: list[tuple[str, discord.ButtonStyle, _Callback]] = [
            (BACK_LABEL, discord.ButtonStyle.secondary, self._on_back),
            ("Admins", discord.ButtonStyle.secondary, self._on_admins),
        ]
        if status.rule.readers != "own":
            buttons.append((COPY_LABEL, discord.ButtonStyle.secondary, self._on_copy))
            if status.agents:
                buttons.append((RELEASE_LABEL, discord.ButtonStyle.danger, self._on_release))
        for label, style, callback in buttons:
            button: discord.ui.Button[discord.ui.LayoutView] = discord.ui.Button(
                label=label, style=style
            )
            button.callback = callback  # type: ignore[method-assign]  # per-instance callback
            row.add_item(button)
        if visibility.outsiders_can_view and status.rule.readers != "own":
            button: discord.ui.Button[discord.ui.LayoutView] = discord.ui.Button(
                label="Make confidential"
            )
            button.callback = self._on_confidential  # type: ignore[method-assign]
            warning_row: discord.ui.ActionRow[discord.ui.LayoutView] = discord.ui.ActionRow(button)
            if can_be_team_channel and not team_room:
                team_button: discord.ui.Button[discord.ui.LayoutView] = discord.ui.Button(
                    label=TEAM_CHANNEL_LABEL
                )
                team_button.callback = self._on_team_channel  # type: ignore[method-assign]
                warning_row.add_item(team_button)
                container.add_item(discord.ui.TextDisplay(TEAM_CHANNEL_NOTE))
            container.add_item(warning_row)
        if team_room:
            # The stored mark, whatever the channel looks like now: it takes effect again
            # when an outside person can view the channel, so it can always be undone.
            off_button: discord.ui.Button[discord.ui.LayoutView] = discord.ui.Button(
                label=TEAM_CHANNEL_OFF_LABEL
            )
            off_button.callback = self._on_team_channel_off  # type: ignore[method-assign]
            container.add_item(discord.ui.ActionRow(off_button))
        roles: discord.ui.RoleSelect[discord.ui.LayoutView] = discord.ui.RoleSelect(
            placeholder="Name your internal roles",
            min_values=0,
            max_values=25,
            default_values=[
                discord.Object(id=int(role_id), type=discord.Role)
                for role_id in internal_role_ids[:25]
            ],
        )
        roles.callback = self._on_internal_roles  # type: ignore[method-assign]
        self.internal_roles_select = roles
        container.add_item(discord.ui.ActionRow(roles))
        if internal_role_ids:
            team: discord.ui.RoleSelect[discord.ui.LayoutView] = discord.ui.RoleSelect(
                placeholder="Name your team roles",
                min_values=0,
                max_values=min(25, len(internal_role_ids)),
                default_values=[
                    discord.Object(id=int(role_id), type=discord.Role)
                    for role_id in team_role_ids[:25]
                ],
            )
            team.callback = self._on_team_roles  # type: ignore[method-assign]
            self.team_roles_select = team
            container.add_item(discord.ui.ActionRow(team))
        row.add_item(self.done_button())  # pyright: ignore[reportArgumentType]  # Button[Self] is the same runtime item
        container.add_item(row)
        self.add_item(container)

    async def _change(
        self,
        interaction: discord.Interaction,
        *,
        readers: ChannelReaders | None = None,
        writers: ChannelWriters | None = None,
        copy: bool = False,
        release: bool = False,
    ) -> None:
        state, tenant_id = self.state, _tenant_id(self.state)
        audit = functools.partial(
            record_panel_write,
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            platform="discord",
            platform_user_id=str(interaction.user.id),
            op="channel_rule",
        )
        if await refuse_if_not_admin(interaction, action=DelegatedAction.CHANNEL_PERMISSIONS):  # pyright: ignore[reportArgumentType]  # only reads user/guild/response
            await audit(outcome="denied", reason="needs_admin")
            return
        await interaction.response.defer()
        try:
            change = await set_channel_rule(
                self.runtime.anthropic,
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                platform="discord",
                channel_id=str(state.channel_id),
                readers=readers,
                writers=writers,
                # `refuse_if_not_admin` above checked the live role.
                subject=build_subject(
                    is_admin=True,
                    platform_user_id=str(interaction.user.id),
                    origin_channel_ids=interaction_origin(interaction),
                ),
                surface="panel",
                default=self.runtime.deployment_default,
                actor_account_id=state.account_id,
                copy=copy,
                channel_label=state.channel_name,
                settings=self.runtime.settings,
                release_agents=release,
            )
        except ChannelRuleRefused as exc:
            await audit(outcome="denied", reason=f"rule:{exc.reason}")
            notice = f"-# {rule_failure_message(exc)}"
        except DaimonError as exc:  # a copy that can't be made
            await audit(outcome="error", reason="failed")
            notice = f"-# {rule_failure_message(exc)}"
        else:
            await audit(outcome="allowed", reason="completed")
            log.info(
                "agent_setup.channel_rule.saved",
                readers=change.rule.readers,
                writers=change.rule.writers,
                copied=bool(change.copied_from),
            )
            notice = "\n\n".join(f"-# {note}" for note in change.notes)
        await self.swap_to(
            interaction,
            await build_permissions_view(
                interaction,
                state=state,
                runtime=self.runtime,
                allowed_user_id=self.allowed_user_id,
                notice=notice,
            ),
        )

    async def _on_confidential(self, interaction: discord.Interaction) -> None:
        await self._change(interaction, readers="own")

    async def _on_team_channel(self, interaction: discord.Interaction) -> None:
        await self._set_team_channel(interaction, on=True)

    async def _on_team_channel_off(self, interaction: discord.Interaction) -> None:
        await self._set_team_channel(interaction, on=False)

    async def _set_team_channel(self, interaction: discord.Interaction, *, on: bool) -> None:
        state, tenant_id = self.state, _tenant_id(self.state)
        audit = functools.partial(
            record_panel_write,
            self.runtime.sessionmaker,
            tenant_id=tenant_id,
            platform="discord",
            platform_user_id=str(interaction.user.id),
            op="channel_rule",
            target_channel_id=str(state.channel_id),
        )
        if await refuse_if_not_admin(interaction, action=DelegatedAction.CHANNEL_PERMISSIONS):  # pyright: ignore[reportArgumentType]  # only reads user/guild/response
            await audit(outcome="denied", reason="needs_admin")
            return
        await interaction.response.defer()
        channel = (
            interaction.guild.get_channel(state.channel_id)
            if interaction.guild is not None
            else None
        )
        try:
            change = await set_team_room(
                self.runtime.sessionmaker,
                tenant_id=tenant_id,
                platform="discord",
                channel_id=str(state.channel_id),
                on=on,
                # `refuse_if_not_admin` above checked the live role.
                subject=build_subject(
                    is_admin=True,
                    platform_user_id=str(interaction.user.id),
                    origin_channel_ids=interaction_origin(interaction),
                ),
                target=_team_room_target(channel),
                actor_account_id=state.account_id,
                surface="panel",
            )
        except TeamRoomRefused as exc:
            await audit(outcome="denied", reason=f"team_room:{exc.reason}")
            notice = f"-# {exc} Nothing was changed."
        except PolicyMovedOn as exc:
            await audit(outcome="error", reason="failed")
            notice = f"-# {exc}"
        else:
            await audit(outcome="allowed", reason="completed")
            log.info("agent_setup.team_room.saved", on=on, changed=change.changed)
            notice = (
                "-# Everyone who can view this channel counts as your team here. "
                "It can take a few seconds to apply."
                if on
                else "-# This channel no longer counts everyone as team. "
                "It can take a few seconds to apply."
            )
        await self.swap_to(
            interaction,
            await build_permissions_view(
                interaction,
                state=state,
                runtime=self.runtime,
                allowed_user_id=self.allowed_user_id,
                notice=notice,
            ),
        )

    async def _on_internal_roles(self, interaction: discord.Interaction) -> None:
        if await refuse_if_not_admin(interaction):  # pyright: ignore[reportArgumentType]
            return
        ids = tuple(str(role.id) for role in self.internal_roles_select.values)
        if str(self.state.guild_id) in ids:
            await interaction.response.send_message(
                "Choose internal roles excluding @everyone.", ephemeral=True
            )
            return
        await interaction.response.defer()
        try:
            async with policy_write_transaction(
                self.runtime.sessionmaker, tenant_id=_tenant_id(self.state)
            ) as session:
                await lock_access_policy(session, tenant_id=_tenant_id(self.state))
                policy, base = await load_access_policy_to_change(
                    session, tenant_id=_tenant_id(self.state)
                )
                # A team role that is no longer internal leaves the team.
                team = tuple(role for role in policy.team_role_ids if role in ids)
                updated = policy.model_copy(
                    update={"internal_role_ids": ids, "team_role_ids": team}
                )
                await set_access_policy(
                    session, tenant_id=_tenant_id(self.state), policy=updated, base=base
                )
            notice = "Internal roles saved."
        except PolicyMovedOn as exc:
            notice = f"-# {exc}"
        await self.swap_to(
            interaction,
            await build_permissions_view(
                interaction,
                runtime=self.runtime,
                state=self.state,
                allowed_user_id=self.allowed_user_id,
                notice=notice,
            ),
        )

    async def _on_team_roles(self, interaction: discord.Interaction) -> None:
        if await refuse_if_not_admin(interaction):  # pyright: ignore[reportArgumentType]
            return
        ids = tuple(str(role.id) for role in self.team_roles_select.values)
        await interaction.response.defer()
        try:
            async with policy_write_transaction(
                self.runtime.sessionmaker, tenant_id=_tenant_id(self.state)
            ) as session:
                await lock_access_policy(session, tenant_id=_tenant_id(self.state))
                policy, base = await load_access_policy_to_change(
                    session, tenant_id=_tenant_id(self.state)
                )
                if not set(ids) <= set(policy.internal_role_ids):
                    notice = "Choose team roles from your internal roles."
                else:
                    updated = policy.model_copy(update={"team_role_ids": ids})
                    await set_access_policy(
                        session, tenant_id=_tenant_id(self.state), policy=updated, base=base
                    )
                    notice = "Team roles saved."
        except PolicyMovedOn as exc:
            notice = f"-# {exc}"
        await self.swap_to(
            interaction,
            await build_permissions_view(
                interaction,
                runtime=self.runtime,
                state=self.state,
                allowed_user_id=self.allowed_user_id,
                notice=notice,
            ),
        )

    async def _on_readers(self, interaction: discord.Interaction) -> None:
        await self._change(interaction, readers=as_readers(self.readers_select.values[0]))

    async def _on_writers(self, interaction: discord.Interaction) -> None:
        await self._change(interaction, writers=as_writers(self.writers_select.values[0]))

    async def _on_copy(self, interaction: discord.Interaction) -> None:
        await self._change(interaction, readers="own", copy=True)

    async def _on_release(self, interaction: discord.Interaction) -> None:
        await self._change(interaction, release=True)

    async def _on_back(self, interaction: discord.Interaction) -> None:
        # Lazy import: the routing screen opens this one.
        from daimon.adapters.discord.agent_setup.routing_view import build_routing_view

        await interaction.response.defer()
        routing = await build_routing_view(
            interaction,
            runtime=self.runtime,
            state=self.state,
            allowed_user_id=self.allowed_user_id,
        )
        await self.swap_to(interaction, routing)

    async def _on_admins(self, interaction: discord.Interaction) -> None:
        from daimon.adapters.discord.agent_setup.admins_view import build_admins_view

        if interaction.guild_id != self.state.guild_id:
            return
        await interaction.response.defer()
        await self.swap_to(
            interaction,
            await build_admins_view(interaction, self.state, self.runtime, self.allowed_user_id),
        )


async def build_permissions_view(
    interaction: discord.Interaction,
    *,
    runtime: DiscordRuntime,
    state: PanelState,
    allowed_user_id: int,
    notice: str | None = None,
) -> PermissionsView:
    async with runtime.sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=_tenant_id(state))
    visibility = (
        OutsiderVisibility(outsiders_can_view=True)
        if policy.internal_role_ids
        else OutsiderVisibility(note=INTERNAL_ROLES_HINT)
    )
    channel = (
        interaction.guild.get_channel(state.channel_id) if interaction.guild is not None else None
    )
    if isinstance(channel, discord.abc.GuildChannel):
        visibility = channel_outsiders(
            channel, policy.internal_role_ids, policy.team_role_ids, policy.team_room_ids
        )
    target = _team_room_target(channel)
    return PermissionsView(
        state,
        runtime=runtime,
        allowed_user_id=allowed_user_id,
        status=channel_rule_status(policy, str(state.channel_id)),
        notice=notice,
        visibility=visibility,
        internal_role_ids=policy.internal_role_ids,
        team_role_ids=policy.team_role_ids,
        team_room=is_team_room(policy, str(state.channel_id)),
        can_be_team_channel=target is not None
        and target.channel_type == discord.ChannelType.text.value
        and not is_client_name(target.name),
    )


def _team_room_target(channel: object) -> TeamRoomTarget | None:
    """What Discord says the panel's channel is, for the mark's own check."""
    if not isinstance(channel, discord.abc.GuildChannel):
        return None
    return TeamRoomTarget(channel_type=channel.type.value, name=channel.name)
