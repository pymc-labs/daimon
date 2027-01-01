"""The set-up panel's one door: who it opens for, and that no control of it stands outside."""

from __future__ import annotations

import ast
import asyncio
import importlib
import inspect
import pkgutil
import textwrap
import uuid
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType
from typing import Any, Self
from unittest.mock import AsyncMock, MagicMock, call

import discord
import httpx
import pytest
import structlog.testing
from cryptography.fernet import Fernet
from daimon.adapters.discord import agent_setup
from daimon.adapters.discord.agent_setup.expiry import ExpiringView
from daimon.adapters.discord.agent_setup.github_home import GitHubHomeView
from daimon.adapters.discord.agent_setup.github_new_repo import NewRepoCard
from daimon.adapters.discord.agent_setup.mcp_access import (
    _McpAccessView,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.discord.agent_setup.new_agent import NewAgentModal
from daimon.adapters.discord.agent_setup.roster_view import RosterView
from daimon.adapters.discord.commands.agent_setup import AgentSetupCog
from daimon.adapters.discord.commands.github import GitHubCog
from daimon.adapters.discord.commands.here import HereCog
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.config import Settings
from daimon.core.discord_card import component_text
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_agent_mcp_token, token_jti
from daimon.core.model_switch import ModelPicker
from daimon.core.models_catalog import ModelChoice
from daimon.core.scope import ChannelScopeRef, DeploymentDefault
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.agent_owners import set_owner
from daimon.core.stores.daimon_admins import change_grant
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.tenants import set_provision_status
from daimon.core.stores.workspace_members import upsert_member
from daimon.testing.builders import provision_workspace
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent
from daimon.testing.room_spaces import save_unreadable_policy
from daimon.testing.shared_helpers import role_and_invitations
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_roster_view import (  # pyright: ignore[reportPrivateUsage]
    _clicker,
    _labels,
    _runtime,
    _text,
)

TEAM_ROLE = 710000000000000001
GUEST_ROLE = 710000000000000002
NO_ROLE = 0
GUILD_ID = 700000000000000031
ROOM_ID = 720000000000000001
THREAD_ID = 730000000000000001
USER_ID = 740000000000000001
OUTSIDE = "Set-up is for this server's team.\n\nTo see which agent answers you here, use /here."
NOT_KNOWN = "I couldn't check your access just now.\n\nTry again in a minute."
MOVED_ON = "This panel has moved on. Use the controls currently shown."
#: What the stored roles and the Daimon-admin grants are read with.
MEMBERSHIP, GRANT = "SELECT workspace_members.role_ids", "SELECT daimon_admins.subject_id"
UNREAD = "Something went wrong on our side.\n\nTry again. If it keeps happening, tell an admin."
CREATE_REFUSED = "Only the team here can create an agent. Ask someone on the team."
CREATED = (
    "**scout** was created. Not answering in any channel yet. An admin can make it answer in "
    "this channel; it will then appear in setup here."
)
ROOM_PANEL = ["## Agents in #acme-room", "**room-agent**", "-# answers here"]


def _mock(shape: type, snowflake: int) -> MagicMock:
    made = MagicMock(spec=shape)
    made.id = snowflake
    return made


def _member(role: int | None, *, server_admin: bool = False) -> MagicMock:
    """Who clicked, with the roles Discord puts on every interaction in a server.

    `NO_ROLE` is a member who holds none of their own. `role=None` is a user object without
    roles, which is what discord.py hands over when it cannot build the member.
    """
    if role is None:
        return _mock(discord.User, USER_ID)
    everyone = _mock(discord.Role, GUILD_ID)
    everyone.is_default.return_value = True
    held = _mock(discord.Role, role)
    held.is_default.return_value = False
    member = _mock(discord.Member, USER_ID)
    member.roles = [everyone] if role == NO_ROLE else [everyone, held]
    member.guild_permissions = discord.Permissions(administrator=server_admin)
    return member


class _Server:
    """A room `room-agent` answers, in a server whose `acme` Space names `space-agent`.

    `provider_reads` holds every request the provider stand-in saw: agents live there.
    `reads_when_answered` is how many of them came before Discord had its answer.
    """

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        tenant_id: uuid.UUID,
        more_agents: tuple[str, ...] = (),
    ) -> None:
        self.sessions, self.tenant_id = sessions, tenant_id
        self.provider_reads: list[str] = []
        self.reads_when_answered = -1
        self.provider_refuses = False
        self.agents = FakeMAState()
        for name in ("room-agent", "space-agent", *more_agents):
            agent = ma_agent(id=f"ag_{name}", name=name, tenant_id=tenant_id)
            self.agents.agents[agent.id] = agent.model_dump(mode="json")
        provider = make_fake_ma_handler(self.agents)

        def handle(request: httpx.Request) -> httpx.Response:
            self.provider_reads.append(f"{request.method} {request.url.path}")
            if self.provider_refuses:
                error = {"type": "invalid_request_error", "message": "no"}
                return httpx.Response(400, json={"type": "error", "error": error})
            return provider(request)

        self.runtime = _runtime(
            sessionmaker=sessions,
            anthropic=build_fake_anthropic(handle),
            default=DeploymentDefault(),
        )

    def click(
        self,
        user: MagicMock,
        *,
        in_thread: bool = False,
        answered: bool = False,
        nowhere: bool = False,
    ) -> MagicMock:
        """An interaction Discord is still waiting on, or one `answered` already."""
        interaction = _clicker()
        response = interaction.response

        async def defer(**_kwargs: object) -> None:
            self.reads_when_answered = len(self.provider_reads)

        response.defer = AsyncMock(side_effect=defer)
        response.is_done.side_effect = lambda: (
            answered
            or any(
                call.await_count
                for call in (
                    response.defer,
                    response.send_message,
                    response.edit_message,
                    response.send_modal,
                )
            )
        )
        interaction.client.runtime = self.runtime
        interaction.user = user
        interaction.guild_id = GUILD_ID
        interaction.data = {"values": []}
        interaction.response.send_modal = AsyncMock()
        interaction.delete_original_response = AsyncMock()
        room = _mock(discord.TextChannel, ROOM_ID)
        room.category_id, room.overwrites = None, {}
        room.name = "acme-room"
        room.permissions_for.return_value = discord.Permissions.all()
        interaction.guild = room.guild = MagicMock(
            spec=discord.Guild, id=GUILD_ID, channels=[room], owner_id=1, roles=[], members=[]
        )
        interaction.guild.fetch_channel = AsyncMock(return_value=room)
        interaction.channel = room
        if in_thread:
            interaction.channel = _mock(discord.Thread, THREAD_ID)
            interaction.channel.parent = room  # a mock takes `parent=` for itself
        if nowhere:
            interaction.channel = _mock(discord.DMChannel, THREAD_ID)
        return interaction

    async def run(self, cog: Any, command: str, user: MagicMock, **where: bool) -> MagicMock:
        interaction = self.click(user, **where)
        interaction.application_id, interaction.token = 750000000000000001, "interaction-token"
        interaction.channel_id = interaction.channel.id
        instance = cog(MagicMock())
        await getattr(instance, command).callback(instance, interaction)
        return interaction

    async def open(self, user: MagicMock, **where: bool) -> RosterView:
        interaction = await self.run(AgentSetupCog, "agent_setup", user, **where)
        view = interaction.edit_original_response.call_args.kwargs["view"]
        assert isinstance(view, RosterView), _told(interaction)
        return view

    async def press(
        self,
        view: discord.ui.LayoutView | discord.ui.View,
        item: Any,
        user: MagicMock,
        *,
        answered: bool = False,
    ) -> MagicMock:
        """One press as discord.py dispatches it: the checks, then the callback."""
        interaction = self.click(user, answered=answered)
        interaction.data["custom_id"] = item.custom_id
        await view._scheduled_task(item, interaction)  # pyright: ignore[reportPrivateUsage]
        return interaction

    def made(self) -> list[str]:
        """The agents the provider holds that were not there before."""
        return [str(a["name"]) for key, a in self.agents.agents.items() if key[:3] != "ag_"]

    async def principals(self) -> int:
        async with self.sessions() as session:
            return await session.scalar(text("SELECT count(*) FROM platform_principals")) or 0

    async def own_the_rooms_agent(self) -> uuid.UUID:
        """Make the person `room-agent`'s owner; returns their account."""
        async with self.sessions.begin() as session:
            principal = await get_or_create_platform_principal(
                session, tenant_id=self.tenant_id, platform="discord", external_id=str(USER_ID)
            )
            await set_owner(
                session,
                tenant_id=self.tenant_id,
                agent_id=derive_agent_uuid(tenant_id=self.tenant_id, ma_agent_id="ag_room-agent"),
                owner_account_id=principal.account_id,
                source="admin_assigned",
            )
        return principal.account_id

    async def keys(self) -> int:
        """How many coding keys there are."""
        async with self.sessions() as session:
            return await session.scalar(text("SELECT count(*) FROM mcp_tokens")) or 0

    async def store_role(self, role: int) -> None:
        """What the stored member list says the person holds."""
        async with self.sessions.begin() as session:
            await upsert_member(
                session,
                tenant_id=self.tenant_id,
                platform_user_id=str(USER_ID),
                is_admin=False,
                now=datetime.now(UTC),
                role_ids=[str(role)],
            )

    @contextmanager
    def reads_of(
        self, marker: str, *, then: str | None = None, **values: str
    ) -> Iterator[list[str]]:
        """The reads that hold `marker`; `then` changes the database right after the first."""
        reads: list[str] = []

        def seen(connection: Any, _cursor: Any, statement: str, *_rest: object) -> None:
            if marker in statement:
                reads.append(statement)
                if then is not None and len(reads) == 1:
                    connection.execute(text(then), values)

        connection = self.sessions.kw["bind"].sync_connection
        event.listen(connection, "after_cursor_execute", seen)
        try:
            yield reads
        finally:
            event.remove(connection, "after_cursor_execute", seen)

    @contextmanager
    def failing(self, marker: str, asked_for: str = "") -> Iterator[None]:
        """The database refuses each statement that holds `marker` and asks for `asked_for`."""

        def refuse(*call: Any) -> None:
            if marker in call[2] and asked_for in str(call[3]):
                raise OperationalError(call[2], None, Exception("connection lost"))

        connection = self.sessions.kw["bind"].sync_connection
        event.listen(connection, "before_cursor_execute", refuse)
        try:
            yield
        finally:
            event.remove(connection, "before_cursor_execute", refuse)

    async def make_daimon_admin(self, *, user: int = USER_ID, revoke: bool = False) -> None:
        """Give the person the Daimon-admin grant, which is not a server admin's standing."""
        async with self.sessions.begin() as session:
            await change_grant(
                session,
                tenant_id=self.tenant_id,
                platform="discord",
                subject_kind="user",
                subject_id=str(user),
                actor_user_id="1",
                is_platform_admin=True,
                revoke=revoke,
            )


def _told(interaction: MagicMock) -> list[str]:
    """Each message of its own this interaction sent."""
    return [
        "\n".join(component_text(call.kwargs["view"].to_components()))
        for call in (
            *interaction.followup.send.await_args_list,
            *interaction.response.send_message.await_args_list,
        )
    ]


def _shown(interaction: MagicMock) -> Any:
    edit = interaction.edit_original_response.call_args or (
        interaction.response.edit_message.call_args
    )
    return edit.kwargs["view"]


def _controls(view: discord.ui.LayoutView) -> list[Any]:
    return [
        item
        for item in view.walk_children()
        if isinstance(item, (discord.ui.Button, discord.ui.Select)) and item.callback
        if getattr(item, "url", None) is None
    ]


def _button(view: discord.ui.LayoutView, label: str) -> Any:
    return next(item for item in _controls(view) if getattr(item, "label", None) == label)


@pytest.fixture
def server(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> Callable[..., Awaitable[_Server]]:
    async def build(
        *,
        room_agent_rule: bool = False,
        space_agent: str | None = "space-agent",
        hold: str = "on",
        more_agents: tuple[str, ...] = (),
    ) -> _Server:
        tenant_id = (await provision_workspace(db_session_factory, str(GUILD_ID))).tenant_id
        await set_provision_status(db_session_factory, tenant_id=tenant_id, status="ready")
        space = {
            "rooms": [str(ROOM_ID)],
            "guest_roles": [str(GUEST_ROLE)],
            **({"agent": space_agent} if space_agent else {}),
        }
        policy = TenantAccessPolicy.model_validate(
            {**from_yaml_spaces({"acme": space}), "internal_role_ids": [str(TEAM_ROLE)]}
        )
        if room_agent_rule:
            policy = policy.model_copy(
                update={"agent_rules": {"room-agent": AgentRule(runs_in=(str(ROOM_ID),))}}
            )
        async with db_session_factory.begin() as session:
            await set_fields(
                session,
                scope=ChannelScopeRef(tenant_id=tenant_id, channel_id=str(ROOM_ID)),
                tenant_id=tenant_id,
                agent_name="room-agent",
            )
            for key, value in (
                ("spaces", "on"),
                ("audience_hold", hold),
                ("github_user_access", "on"),
            ):
                await set_feature_value(
                    session,
                    tenant_id=tenant_id,
                    target=FeatureTarget("workspace"),
                    key=key,
                    value=value,
                    set_by=None,
                    surface="cli",
                )
            await set_access_policy(session, tenant_id=tenant_id, policy=policy)
        return _Server(db_session_factory, tenant_id, more_agents)

    return build


Build = Callable[..., Awaitable[_Server]]


def _github_app_settings() -> Settings:
    """An install whose GitHub App is complete, so `/github connect` can offer its link."""
    return Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://test:test@localhost/daimon_test"},
            "anthropic": {"api_key": "test"},
            "mcp": {"public_url": "https://mcp.test/mcp", "jwt_secret": "s" * 32},
            "crypto": {"keys": [Fernet.generate_key().decode()]},
            "github_app": {
                "app_id": "1",
                "app_slug": "app",
                "private_key": "key",
                "client_id": "client",
                "client_secret": "secret",
            },
        }
    )


@pytest.mark.parametrize("in_thread", [False, True], ids=["room", "thread"])
@pytest.mark.parametrize(
    ("role", "words"), [(GUEST_ROLE, OUTSIDE), (None, NOT_KNOWN)], ids=["outside", "not-known"]
)
async def test_the_door_opens_no_agent_for_an_outside_person(
    server: Build, role: int | None, words: str, in_thread: bool
) -> None:
    here = await server()
    before = await here.principals()

    interaction = await here.run(AgentSetupCog, "agent_setup", _member(role), in_thread=in_thread)

    assert _told(interaction) == [words]
    interaction.edit_original_response.assert_not_awaited()
    assert here.provider_reads == []
    assert await here.principals() == before


@pytest.mark.parametrize(
    ("role", "stored", "words"),
    [(NO_ROLE, None, OUTSIDE), (None, GUEST_ROLE, OUTSIDE), (None, None, NOT_KNOWN)],
    ids=["a-member-without-roles", "stored-guest-role", "no-roles-known-anywhere"],
)
async def test_no_roles_is_outside_and_unread_roles_are_not_known(
    server: Build, role: int | None, stored: int | None, words: str
) -> None:
    here = await server()
    if stored is not None:
        await here.store_role(stored)

    interaction = await here.run(AgentSetupCog, "agent_setup", _member(role))

    assert _told(interaction) == [words]
    interaction.edit_original_response.assert_not_awaited()


@pytest.mark.parametrize("hold", ["off", "shadow"], ids=["off", "report-only"])
@pytest.mark.parametrize("role", [GUEST_ROLE, NO_ROLE, None], ids=["guest", "no-role", "no-roles"])
async def test_the_panel_opens_for_everyone_while_outside_people_are_not_held(
    server: Build, role: int | None, hold: str
) -> None:
    """Passes without the door too: it keeps the door from shutting where the hold is not On."""
    here = await server(hold=hold)

    interaction = await here.run(AgentSetupCog, "agent_setup", _member(role))

    assert _told(interaction) == []
    assert _text(_shown(interaction)).splitlines() == ROOM_PANEL
    assert "⚙️ Set up room-agent" in _labels(_shown(interaction))


async def test_every_control_of_a_panel_still_open_shows_an_outside_person_the_card(
    server: Build,
) -> None:
    """The panel was opened by someone on the team who has since lost that role.

    Eleven agents, so that the first page carries the paging buttons.
    """
    here = await server(more_agents=tuple(f"spare-{n}" for n in range(1, 10)))
    admin, guest = _member(TEAM_ROLE, server_admin=True), _member(GUEST_ROLE)
    roster = await here.open(admin)
    assert _labels(roster) == [
        *["🔍 Details"] * 8,
        "⚙️ Set up room-agent",
        "➕ New agent",
        "📍 Who answers where",
        "🐙 GitHub",
        "Done",
        "◀ Previous",
        "Next ▶",
    ]
    turned = await here.open(admin)
    last_page = _shown(await here.press(turned, _button(turned, "Next ▶"), admin))
    assert _labels(last_page).count("🔍 Details") == 3
    screens: list[discord.ui.LayoutView] = [roster, last_page]
    for label in ("🔍 Details", "📍 Who answers where"):
        opened = await here.open(admin)
        screens.append(_shown(await here.press(opened, _button(opened, label), admin)))
    assert len({type(screen) for screen in screens}) == 3
    here.provider_reads.clear()

    pressed = 0
    for screen in screens:
        for item in _controls(screen):
            for answered in (False, True):
                interaction = await here.press(screen, item, guest, answered=answered)
                assert _told(interaction) == [OUTSIDE], getattr(item, "label", item)
                interaction.response.defer.assert_not_awaited()
                interaction.response.send_modal.assert_not_awaited()
                interaction.response.edit_message.assert_not_awaited()
                interaction.edit_original_response.assert_not_awaited()
                pressed += 1
    assert pressed >= 60

    form = NewAgentModal(roster)
    sent = here.click(guest)
    await form._scheduled_task(sent, [], {})  # pyright: ignore[reportPrivateUsage]
    assert _told(sent) == [OUTSIDE]
    assert here.provider_reads == []


async def test_a_model_search_sent_by_an_outside_person_changes_nothing(server: Build) -> None:
    """The form is the one the button opens, sent as Discord sends it."""
    here = await server()
    staff, guest = _member(TEAM_ROLE), _member(GUEST_ROLE)
    roster = await here.open(staff)
    details = _shown(await here.press(roster, _button(roster, "🔍 Details"), staff))
    choices = tuple(
        ModelChoice(
            id=f"m{n}", label=f"Model {n}", description=None, is_default=False, provider="openai"
        )
        for n in range(40)
    )
    details.state.model_picker = ModelPicker(choices=choices, current=choices[0].model)
    details = details._details_view()

    async def search() -> tuple[Any, list[Any]]:
        opened = await here.press(details, _button(details, "Search models"), staff)
        form = opened.response.send_modal.await_args.args[0]
        field = {"type": 4, "custom_id": form.query.custom_id, "value": "model 3"}
        assert form.timeout == 600, "as long as the panel"
        return form, [{"type": 1, "components": [field]}]

    for answered in (False, True):
        form, sent = await search()
        refused = here.click(guest, answered=answered)
        await form._scheduled_task(refused, sent, {})
        assert _told(refused) == [OUTSIDE]
        assert details.state.model_query == ""
        refused.edit_original_response.assert_not_awaited()
        refused.response.edit_message.assert_not_awaited()
        assert form.is_finished(), "a refused form is over"

    form, sent = await search()
    searched = here.click(staff)
    await form._scheduled_task(searched, sent, {})
    assert _told(searched) == [] and details.state.model_query == "model 3"
    [models] = [item for item in _controls(_shown(searched)) if item.type.name == "select"]
    assert [option.value for option in models.options] == [
        f"openai:m{n}" for n in (3, *range(30, 40))
    ]


async def test_staff_and_admins_open_the_rooms_agent_and_set_it_up(server: Build) -> None:
    """An admin sets up the room, even one who also holds a guest role."""
    here = await server()
    staff, admin = _member(TEAM_ROLE), _member(GUEST_ROLE, server_admin=True)

    for user, agents in ((staff, ["room-agent"]), (admin, ["room-agent", "space-agent"])):
        view = await here.open(user)
        assert [agent.name for agent in view.state.roster_agents] == agents
        assert view.state.answering is not None and view.state.answering.name == "room-agent"
        assert "⚙️ Set up room-agent" in _labels(view)
        details = _shown(await here.press(view, _button(view, "🔍 Details"), user))
        assert "## room-agent" in _text(details)

    await here.make_daimon_admin()
    granted = await here.open(_member(GUEST_ROLE))
    assert granted.state.answering is not None and granted.state.answering.name == "room-agent"


@pytest.mark.parametrize(
    ("role", "admin", "answer"),
    [
        (TEAM_ROLE, None, CREATED),
        (GUEST_ROLE, "server", CREATED),
        (GUEST_ROLE, "daimon", "## scout"),
        (GUEST_ROLE, None, CREATE_REFUSED),
        (NO_ROLE, None, CREATE_REFUSED),
        (None, None, NOT_KNOWN),
    ],
    ids=["staff", "server-admin", "daimon-admin", "guest", "no-role", "not-known"],
)
async def test_core_decides_who_creates_an_agent_even_past_the_door(
    server: Build, role: int | None, admin: str | None, answer: str
) -> None:
    """The form's own handler with no door before it is what a control that forgot it would be."""
    here = await server()
    if admin == "daimon":
        await here.make_daimon_admin()
    opened = await here.open(_member(TEAM_ROLE))
    form = await _new_agent_form(here, opened, _member(TEAM_ROLE))
    sent = here.click(_member(role, server_admin=admin == "server"))

    with structlog.testing.capture_logs() as logs:
        await form.on_submit(sent)

    refused = answer in (CREATE_REFUSED, NOT_KNOWN)
    assert here.made() == ([] if refused else ["scout"])
    if admin == "daimon":  # their panel lists every agent, so it shows them the new one
        assert _told(sent) == [] and _text(_shown(sent)).splitlines()[0] == answer
    else:
        assert _told(sent) == [answer], "the sentence alone: an expected refusal has no Ref"
    assert {log["log_level"] for log in logs} <= {"debug", "info"}, logs
    assert "agent_setup.new.created" not in {log["event"] for log in logs if refused}


async def test_back_from_github_gives_a_daimon_admin_the_panel_the_command_gives(
    server: Build,
) -> None:
    """They also hold the guest role, so `/github home` itself is about their Space's agent."""
    here = await server()
    await here.make_daimon_admin()
    person = _member(GUEST_ROLE)

    command = await here.open(person)
    home = _shown(await here.run(GitHubCog, "home", person))
    from_panel = _shown(await here.press(command, _button(command, "🐙 GitHub"), person))
    for github in (home, from_panel):
        assert _text(github).splitlines() == [
            "## GitHub",
            "space-agent: no repos yet",
            "Personal link",
            "GitHub isn't linked.",
        ]
    backs = []
    for github in (home, from_panel):
        here.provider_reads.clear()
        pressed = await here.press(github, _button(github, "◀ Back"), person)
        pressed.response.defer.assert_awaited_once()
        assert here.reads_when_answered == 0 and here.provider_reads != []
        assert _told(pressed) == []
        backs.append(_shown(pressed))

    for panel in (command, *backs):
        assert [agent.name for agent in panel.state.roster_agents] == ["room-agent", "space-agent"]
        assert panel.state.answering is not None and panel.state.answering.name == "room-agent"
        assert "⚙️ Set up room-agent" in _labels(panel)


BOTH_AGENTS, ROOM_ONLY = ["room-agent", "space-agent"], ["room-agent"]


@pytest.mark.parametrize("way_in", ["command", "back"])
@pytest.mark.parametrize("grant", ["disappears", "appears"])
async def test_a_grant_that_changes_during_a_press_never_gives_a_guest_the_teams_roster(
    server: Build, way_in: str, grant: str
) -> None:
    """One read of the grant settles both the door and the roster behind it."""
    here = await server()
    home = _shown(await here.run(GitHubCog, "home", _member(TEAM_ROLE)))
    now, then = (USER_ID, 1) if grant == "disappears" else (1, USER_ID)
    await here.make_daimon_admin(user=now)
    guest = _member(GUEST_ROLE)

    with here.reads_of(
        GRANT, then="UPDATE daimon_admins SET subject_id = :now", now=str(then)
    ) as reads:
        if way_in == "command":
            pressed = await here.run(AgentSetupCog, "agent_setup", guest)
        else:
            pressed = await here.press(home, _button(home, "◀ Back"), guest)

    assert len(reads) == 1
    if grant == "disappears":
        panel = _shown(pressed)
        assert [agent.name for agent in panel.state.roster_agents] == BOTH_AGENTS
        assert panel.state.is_admin is True
    else:
        assert _told(pressed) == [OUTSIDE]
        pressed.edit_original_response.assert_not_awaited()


@pytest.mark.parametrize(
    "label", ["🔍 Details", "📍 Who answers where", "➕ New agent", "🐙 GitHub"]
)
@pytest.mark.parametrize(
    ("opened_as", "drawn", "now"),
    [("admin", BOTH_AGENTS, ROOM_ONLY), ("staff", ROOM_ONLY, BOTH_AGENTS)],
    ids=["demoted", "promoted"],
)
async def test_an_open_panel_is_drawn_again_when_the_persons_authority_has_changed(
    server: Build, label: str, opened_as: str, drawn: list[str], now: list[str]
) -> None:
    """They stay on the team, so the door is open to them before and after."""
    here = await server()
    staff = _member(TEAM_ROLE)
    await here.make_daimon_admin(revoke=opened_as == "staff")
    panel = await here.open(staff)
    assert [agent.name for agent in panel.state.roster_agents] == drawn
    await here.make_daimon_admin(revoke=opened_as == "admin")

    pressed = await here.press(panel, _button(panel, label), staff)

    shown = _shown(pressed)
    assert isinstance(shown, RosterView) and _told(pressed) == []
    assert [agent.name for agent in shown.state.roster_agents] == now
    assert shown.state.is_admin is (opened_as == "staff")
    pressed.response.send_modal.assert_not_awaited()
    assert _told(await here.press(panel, _button(panel, label), staff)) == [MOVED_ON]
    again = await here.press(shown, _button(shown, label), staff)
    assert _told(again) == [] and not isinstance(
        again.edit_original_response.call_args and _shown(again), RosterView
    )


async def _new_agent_form(here: _Server, panel: RosterView, user: MagicMock) -> Any:
    """The form as the panel's own button opens it, filled in and not sent."""
    opened = await here.press(panel, _button(panel, "➕ New agent"), user)
    form = opened.response.send_modal.await_args.args[0]
    form.name_label.component._value = "scout"
    model = form.model_label.component
    model._values = [model.options[0].value]
    return form


@pytest.mark.parametrize("waits_for", ["the-read-of-who-pressed", "discord-taking-it-away"])
async def test_a_form_sent_once_done_is_pressed_makes_nothing(
    server: Build, waits_for: str
) -> None:
    here = await server()
    staff = _member(TEAM_ROLE)
    panel = await here.open(staff)
    form = await _new_agent_form(here, panel, staff)
    button = _button(panel, "Done")
    done, sent = here.click(staff), here.click(staff)
    done.data["custom_id"] = button.custom_id
    waiting, over = asyncio.Event(), asyncio.Event()

    async def wait() -> None:
        waiting.set()
        await over.wait()

    class HeldSession(AsyncSession):
        async def __aenter__(self) -> Self:
            await wait()
            return await super().__aenter__()

    if waits_for == "the-read-of-who-pressed":
        held = async_sessionmaker(class_=HeldSession, **here.sessions.kw)
        done.client.runtime = replace(here.runtime, sessionmaker=held)
    else:
        done.delete_original_response.side_effect = wait
    closing = asyncio.create_task(panel._scheduled_task(button, done))
    async with hang_limit("Done to end the open form"):
        await waiting.wait()
        done.delete_original_response.assert_has_awaits(
            [] if waits_for == "the-read-of-who-pressed" else [call()]
        )
        await form._scheduled_task(sent, [], {})
        over.set()
        await closing

    assert _told(sent) == [MOVED_ON] and form.is_finished()
    assert here.made() == []
    assert _told(done) == [] and done.delete_original_response.await_count == 1


@pytest.mark.parametrize("fails", ["the-read-of-who-pressed", "the-defer", "the-delete"])
async def test_a_done_that_fails_leaves_the_panel_working(server: Build, fails: str) -> None:
    """Its buttons and a form that was open work, and it still expires."""
    here = await server()
    staff = _member(TEAM_ROLE)
    await here.store_role(TEAM_ROLE)
    panel = await here.open(staff)
    form = await _new_agent_form(here, panel, staff)
    done = _button(panel, "Done")

    lost = discord.DiscordServerError(MagicMock(status=503, reason="lost"), "lost")
    if fails == "the-read-of-who-pressed":  # a click without roles reads the stored ones
        with here.failing(MEMBERSHIP):
            failed = await here.press(panel, done, _member(None))
        [told] = _told(failed)
        assert told.startswith(UNREAD)
    else:
        failed = here.click(staff)
        failed.data["custom_id"] = done.custom_id
        losing = failed.response.defer if fails == "the-defer" else failed.delete_original_response
        losing.side_effect = lost
        await panel._scheduled_task(done, failed)  # pyright: ignore[reportPrivateUsage]

    sent = here.click(staff)
    await form._scheduled_task(sent, [], {})
    assert here.made() == ["scout"]
    assert _told(sent) == [CREATED]
    opened = await here.press(panel, _button(panel, "➕ New agent"), staff)
    assert _told(opened) == [] and opened.response.send_modal.await_count == 1
    await panel.on_timeout()
    shown: Any = panel._render_interaction  # pyright: ignore[reportPrivateUsage]
    assert _text(_shown(shown)).splitlines()[0] == "## ⏳ Panel expired"


async def test_a_form_shows_an_admin_their_new_agent_after_a_done_that_failed(
    server: Build,
) -> None:
    here = await server()
    staff = _member(TEAM_ROLE)
    await here.make_daimon_admin()
    panel = await here.open(staff)
    form = await _new_agent_form(here, panel, staff)
    done, failed = _button(panel, "Done"), here.click(staff)
    failed.data["custom_id"] = done.custom_id
    failed.delete_original_response.side_effect = discord.DiscordServerError(
        MagicMock(status=503, reason="lost"), "lost"
    )
    await panel._scheduled_task(done, failed)  # pyright: ignore[reportPrivateUsage]

    sent = here.click(staff)
    await form._scheduled_task(sent, [], {})
    assert _told(sent) == [] and _text(_shown(sent)).splitlines()[0] == "## scout"


async def test_done_pressed_twice_closes_the_panel_once(server: Build) -> None:
    here = await server()
    staff = _member(TEAM_ROLE)
    panel = await here.open(staff)
    done, first = _button(panel, "Done"), here.click(staff)
    first.data["custom_id"] = done.custom_id
    waiting, over = asyncio.Event(), asyncio.Event()

    async def taking_it_away() -> None:
        waiting.set()
        await over.wait()

    first.delete_original_response.side_effect = taking_it_away
    closing = asyncio.create_task(panel._scheduled_task(done, first))  # pyright: ignore[reportPrivateUsage]
    async with hang_limit("the first Done to take the panel away"):
        await waiting.wait()
        second = await here.press(panel, done, staff)
        over.set()
        await closing

    assert _told(first) == [] and first.delete_original_response.await_count == 1
    assert _told(second) == [MOVED_ON] and second.delete_original_response.await_count == 0
    assert panel.is_finished()


async def test_done_ends_a_panel_that_its_person_took_away_themselves(server: Build) -> None:
    here = await server()
    staff = _member(TEAM_ROLE)
    panel = await here.open(staff)
    done, pressed = _button(panel, "Done"), here.click(staff)
    pressed.data["custom_id"] = done.custom_id
    pressed.delete_original_response.side_effect = discord.NotFound(
        MagicMock(status=404, reason="Not Found"), "Unknown Message"
    )
    await panel._scheduled_task(done, pressed)  # pyright: ignore[reportPrivateUsage]
    assert _told(pressed) == [] and panel.is_finished()
    assert _told(await here.press(panel, done, staff)) == [MOVED_ON]


async def test_done_works_the_second_time_once_the_first_failed(server: Build) -> None:
    here = await server()
    staff = _member(TEAM_ROLE)
    await here.store_role(TEAM_ROLE)
    panel = await here.open(staff)

    with here.failing(MEMBERSHIP):
        await here.press(panel, _button(panel, "Done"), _member(None))
    again = await here.press(panel, _button(panel, "Done"), staff)

    assert _told(again) == [] and again.delete_original_response.await_count == 1
    assert panel.is_finished()


async def test_done_on_a_panel_that_has_moved_on_leaves_the_newer_one(server: Build) -> None:
    here = await server()
    staff = _member(TEAM_ROLE)
    await here.make_daimon_admin()
    old = await here.open(staff)
    await here.make_daimon_admin(revoke=True)
    newer = _shown(await here.press(old, _button(old, "🔍 Details"), staff))

    stale = await here.press(old, _button(old, "Done"), staff)

    assert _told(stale) == [MOVED_ON] and stale.delete_original_response.await_count == 0
    opened = await here.press(newer, _button(newer, "➕ New agent"), staff)
    assert _told(opened) == [] and opened.response.send_modal.await_count == 1


@pytest.mark.parametrize("meanwhile", ["another-screen", "the-expiry"])
async def test_what_happens_while_a_done_fails_is_kept(server: Build, meanwhile: str) -> None:
    here = await server()
    staff = _member(TEAM_ROLE)
    panel = await here.open(staff)
    opened: Any = panel._render_interaction  # pyright: ignore[reportPrivateUsage]
    opened.edit_original_response.reset_mock()
    button, done = _button(panel, "Done"), here.click(staff)
    done.data["custom_id"] = button.custom_id

    async def lost() -> None:
        if meanwhile == "another-screen":
            ExpiringView().bind_render_interaction(here.click(staff), panel=panel.state)
        else:  # as discord.py ends a view whose time is up
            panel.stop()
            await panel.on_timeout()
            opened.edit_original_response.assert_not_awaited()
        raise discord.DiscordServerError(MagicMock(status=503, reason="lost"), "lost")

    done.delete_original_response.side_effect = lost
    await panel._scheduled_task(button, done)  # pyright: ignore[reportPrivateUsage]

    pressed = await here.press(panel, _button(panel, "🔍 Details"), staff)
    if meanwhile == "another-screen":
        assert _told(pressed) == [MOVED_ON]
        opened.edit_original_response.assert_not_awaited()
    else:
        assert _text(_shown(opened)).splitlines()[0] == "## ⏳ Panel expired"


async def test_a_press_without_an_id_is_done_only_on_no_screen(server: Build) -> None:
    """A screen without Done has no Done press, whatever the press calls itself."""
    here = await server()
    staff = _member(TEAM_ROLE)
    panel = await here.open(staff)
    github = _shown(await here.press(panel, _button(panel, "🐙 GitHub"), staff))
    assert "Done" not in _labels(github)
    before = github.state.render_seq
    press = here.click(staff)
    press.data["custom_id"] = ""

    assert await github.interaction_check(press) is True
    assert github.state.render_seq == before


@pytest.mark.parametrize("roster", ["not-yet-drawn-again", "drawn-again-by-another-press"])
async def test_a_form_sent_after_a_demotion_makes_nothing(server: Build, roster: str) -> None:
    here = await server()
    staff = _member(TEAM_ROLE)
    await here.make_daimon_admin()
    panel = await here.open(staff)
    form = await _new_agent_form(here, panel, staff)
    assert form.timeout == 600, "as long as the panel"
    await here.make_daimon_admin(revoke=True)
    if roster == "drawn-again-by-another-press":
        await here.press(panel, _button(panel, "🔍 Details"), staff)
    here.provider_reads.clear()

    sent = here.click(staff)
    await form._scheduled_task(sent, [], {})  # pyright: ignore[reportPrivateUsage]

    assert "POST /v1/agents" not in here.provider_reads and form.is_finished()
    if roster == "drawn-again-by-another-press":
        assert _told(sent) == [MOVED_ON]
    else:
        assert _text(_shown(sent)).splitlines() == ROOM_PANEL


async def test_a_panel_that_cannot_be_drawn_again_stays_shut_until_it_can(server: Build) -> None:
    here = await server()
    staff = _member(TEAM_ROLE)
    await here.make_daimon_admin()
    panel = await here.open(staff)
    await here.make_daimon_admin(revoke=True)

    here.provider_refuses = True
    refused = await here.press(panel, _button(panel, "📍 Who answers where"), staff)
    here.provider_refuses = False
    shown = _shown(await here.press(panel, _button(panel, "📍 Who answers where"), staff))

    [told] = _told(refused)
    assert told.splitlines()[0] == "Daimon's AI service couldn't accept the request."
    refused.edit_original_response.assert_not_awaited()
    assert _text(shown).splitlines() == ROOM_PANEL


@pytest.mark.parametrize("unread", [MEMBERSHIP, GRANT], ids=["membership", "grant"])
@pytest.mark.parametrize(
    "who", [GUEST_ROLE, TEAM_ROLE], ids=["a-daimon-admin-with-a-guest-role", "staff"]
)
@pytest.mark.parametrize("way_in", ["command", "a-button"])
async def test_a_database_that_fails_during_the_read_is_said_and_is_no_refusal(
    server: Build, way_in: str, who: int, unread: str
) -> None:
    here = await server()
    await here.store_role(who)
    await here.make_daimon_admin(revoke=who == TEAM_ROLE)
    # Only a click without roles reads the stored ones, and then there is no grant to read.
    opener, person = _member(who), _member(None if unread == MEMBERSHIP else who)
    panel = await here.open(opener)

    with here.failing(unread):
        if way_in == "command":
            pressed = await here.run(AgentSetupCog, "agent_setup", person)
        else:
            pressed = await here.press(panel, _button(panel, "🔍 Details"), person)

    [told] = _told(pressed)
    assert told.startswith(UNREAD)
    pressed.edit_original_response.assert_not_awaited()


@pytest.mark.parametrize("marker", [MEMBERSHIP, GRANT], ids=["membership", "grant"])
@pytest.mark.parametrize(
    "press",
    ["command", "🔍 Details", "📍 Who answers where", "➕ New agent", "🐙 GitHub", "◀ Back"],
)
async def test_one_press_reads_who_it_is_once(server: Build, press: str, marker: str) -> None:
    """Without roles on the click the stored ones are read; only a server member has a grant.

    Who answers where reads the grant once more, for another right: picking environments.
    """
    here = await server()
    await here.store_role(TEAM_ROLE)
    person = _member(None) if marker == MEMBERSHIP else _member(TEAM_ROLE)
    page = await here.open(person)
    if press == "◀ Back":
        page = _shown(await here.press(page, _button(page, "🐙 GitHub"), person))

    with here.reads_of(marker) as reads:
        if press == "command":
            await here.run(AgentSetupCog, "agent_setup", person)
        else:
            await here.press(page, _button(page, press), person)

    assert len(reads) == (2 if (press, marker) == ("📍 Who answers where", GRANT) else 1)


@pytest.mark.parametrize("opened_from", ["/github home", "the set-up panel"])
async def test_an_expired_github_page_names_the_command_that_opens_it_for_everyone(
    server: Build, opened_from: str
) -> None:
    here = await server()
    staff = _member(TEAM_ROLE)
    if opened_from == "/github home":
        opened = await here.run(GitHubCog, "home", staff)
    else:
        panel = await here.open(staff)
        opened = await here.press(panel, _button(panel, "🐙 GitHub"), staff)
    home = _shown(opened)

    await home.on_timeout()

    sent = opened.edit_original_response
    edit = sent.return_value.edit if opened_from == "/github home" else sent
    assert _text(edit.await_args.kwargs["view"]) == (
        "### GitHub panel expired\nRun `/github home` to continue."
    )


@pytest.mark.parametrize("command", ["home", "connect"])
async def test_a_github_command_that_fails_answers_instead_of_thinking(
    server: Build, command: str
) -> None:
    here = await server()
    here.runtime = replace(here.runtime, settings=_github_app_settings())
    guest = _member(GUEST_ROLE)

    nowhere = await here.run(GitHubCog, command, guest, nowhere=True)
    with here.failing("FROM platform_principals"):
        unread = await here.run(GitHubCog, command, guest)

    [told], [failed] = _told(nowhere), _told(unread)
    assert told.startswith(f"Run `/github {command}` in a server channel.")
    assert failed.startswith(UNREAD)


async def test_github_on_an_open_panel_is_about_who_presses_it_now(server: Build) -> None:
    """A Daimon admin of the team opened the panel. Since then they hold the guest role, so
    set-up stays open to them and GitHub is about their Space's agent."""
    here = await server()
    await here.make_daimon_admin()
    panel = await here.open(_member(TEAM_ROLE))
    shown_before = panel.state.roster_agents
    person = _member(GUEST_ROLE)

    command = _shown(await here.run(GitHubCog, "home", person))
    pressed = _shown(await here.press(panel, _button(panel, "🐙 GitHub"), person))

    for github in (command, pressed):
        assert _text(github).splitlines() == [
            "## GitHub",
            "space-agent: no repos yet",
            "Personal link",
            "GitHub isn't linked.",
        ]
        assert _labels(github) == ["Link GitHub", "◀ Back"]
    assert pressed.state is panel.state
    assert pressed.state.roster_agents == shown_before, "the set-up roster is left alone"
    back = _shown(await here.press(pressed, _button(pressed, "◀ Back"), person))
    assert back.state is panel.state and "⚙️ Set up room-agent" in _labels(back)


async def test_github_on_an_open_panel_says_so_when_the_agents_cannot_be_read(
    server: Build,
) -> None:
    here = await server()
    admin = _member(TEAM_ROLE, server_admin=True)
    roster = await here.open(admin)

    here.provider_refuses = True
    refused = await here.press(roster, _button(roster, "🐙 GitHub"), admin)
    here.provider_refuses = False
    github = _shown(await here.press(roster, _button(roster, "🐙 GitHub"), admin))

    [told] = _told(refused)
    assert told.splitlines()[0] == "Daimon's AI service couldn't accept the request."
    refused.edit_original_response.assert_not_awaited()
    assert "room-agent: no repos yet" in _text(github)


async def test_github_on_an_open_panel_answers_before_it_reads_and_says_when_it_cannot(
    server: Build,
) -> None:
    here = await server()
    staff = _member(TEAM_ROLE)
    panel = await here.open(staff)

    with here.failing("FROM feature_values", "github_user_access"):  # only the button reads it
        pressed = await here.press(panel, _button(panel, "🐙 GitHub"), staff)

    pressed.response.defer.assert_awaited_once()
    [told] = _told(pressed)
    assert told.startswith(UNREAD)


async def test_an_outside_person_gets_no_coding_key_for_an_agent_that_is_not_theirs(
    server: Build,
) -> None:
    """Past the door, by the key's own rule. Passes on the base too: this must not change."""
    here = await server()
    here.runtime = replace(here.runtime, settings=_github_app_settings())
    staff = _member(TEAM_ROLE)
    panel = await here.open(staff)
    details = _shown(await here.press(panel, _button(panel, "🔍 Details"), staff))

    refused = here.click(_member(GUEST_ROLE))
    await details._on_coding_tools(refused)

    [told] = _told(refused)
    assert told.startswith("Only an admin or this agent's owner can make a coding key.")
    assert await here.keys() == 0


async def test_back_keeps_the_page_and_says_so_when_the_agents_cannot_be_read(
    server: Build,
) -> None:
    here = await server(more_agents=tuple(f"spare-{n}" for n in range(1, 10)))
    admin = _member(TEAM_ROLE, server_admin=True)
    roster = await here.open(admin)
    second = _shown(await here.press(roster, _button(roster, "Next ▶"), admin))
    github = _shown(await here.press(second, _button(second, "🐙 GitHub"), admin))

    here.provider_refuses = True
    refused = await here.press(github, _button(github, "◀ Back"), admin)
    here.provider_refuses = False
    back = _shown(await here.press(github, _button(github, "◀ Back"), admin))

    [told] = _told(refused)
    assert told.splitlines()[0] == "Daimon's AI service couldn't accept the request."
    refused.edit_original_response.assert_not_awaited()
    assert _labels(back).count("🔍 Details") == 3


@pytest.mark.parametrize(
    ("role", "server_admin"),
    [(GUEST_ROLE, False), (None, False), (TEAM_ROLE, False), (GUEST_ROLE, True)],
    ids=["outside", "not-known", "staff", "admin"],
)
async def test_github_connect_without_an_agent_connects_the_rooms_agent(
    server: Build, role: int | None, server_admin: bool
) -> None:
    """The person owns the room's agent. Passes on the base too: this must not change."""
    here = await server()
    here.runtime = replace(here.runtime, settings=_github_app_settings())
    account_id = await here.own_the_rooms_agent()

    sent = await here.run(GitHubCog, "connect", _member(role, server_admin=server_admin))

    assert [told.splitlines()[0] for told in _told(sent)] == ["### Connect GitHub"]
    _role, invitations = await role_and_invitations(here.sessions, account_id)
    assert [row["agent_ma_id"] for row in invitations] == ["ag_room-agent"]


@pytest.mark.parametrize("room_agent_rule", [False, True], ids=["no-rule", "own-rule-names-room"])
async def test_github_home_stays_open_and_lists_what_answers_the_person(
    server: Build, room_agent_rule: bool
) -> None:
    here = await server(room_agent_rule=room_agent_rule)
    guest = _member(GUEST_ROLE)

    home = _shown(await here.run(GitHubCog, "home", guest))
    staff_home = _shown(await here.run(GitHubCog, "home", _member(TEAM_ROLE)))

    assert _text(home).splitlines()[:3] == [
        "## GitHub",
        "space-agent: no repos yet",
        "Personal link",
    ]
    assert "room-agent: no repos yet" in _text(staff_home) and "space-agent" not in _text(
        staff_home
    )


@pytest.mark.parametrize(
    ("space_agent", "line"),
    [("space-agent", "No agents here yet."), (None, "room-agent: no repos yet")],
    ids=["a-space-names-an-agent", "no-space-names-an-agent"],
)
async def test_github_home_lists_the_rooms_agent_to_a_not_known_person_only_without_a_space_agent(
    server: Build, space_agent: str | None, line: str
) -> None:
    """With no agent chosen by role, the unread roles cannot change the room's answer, so that
    case passes on the base too."""
    here = await server(space_agent=space_agent)

    home = _shown(await here.run(GitHubCog, "home", _member(None)))

    assert _text(home).splitlines() == ["## GitHub", line, "Personal link", "GitHub isn't linked."]


@pytest.mark.parametrize(
    ("role", "server_admin", "buttons"),
    [
        (GUEST_ROLE, False, ["Link GitHub"]),
        (None, False, ["Link GitHub"]),
        (TEAM_ROLE, False, ["Link GitHub", "◀ Back"]),
        (GUEST_ROLE, True, ["Link GitHub", "Connect repos", "◀ Back"]),
    ],
    ids=["outside", "not-known", "staff", "admin"],
)
async def test_github_home_offers_back_only_to_who_the_setup_panel_opens_for(
    server: Build, role: int | None, server_admin: bool, buttons: list[str]
) -> None:
    here = await server()
    home = _shown(await here.run(GitHubCog, "home", _member(role, server_admin=server_admin)))
    assert _labels(home) == buttons


@pytest.mark.parametrize(
    ("stored", "then", "line", "buttons"),
    [
        (TEAM_ROLE, GUEST_ROLE, "room-agent: no repos yet", ["Link GitHub", "◀ Back"]),
        (GUEST_ROLE, TEAM_ROLE, "space-agent: no repos yet", ["Link GitHub"]),
    ],
    ids=["leaves-the-team", "joins-the-team"],
)
async def test_one_read_of_the_membership_decides_the_agents_and_back(
    server: Build, stored: int, then: int, line: str, buttons: list[str]
) -> None:
    """Discord sent no roles, and the stored ones change as soon as they have been read."""
    here = await server()
    await here.store_role(stored)

    with here.reads_of(
        MEMBERSHIP,
        then="UPDATE workspace_members SET role_ids = ARRAY[:now]",
        now=str(then),
    ) as reads:
        home = _shown(await here.run(GitHubCog, "home", _member(None)))

    assert len(reads) == 1
    assert _text(home).splitlines()[1] == line
    assert _labels(home) == buttons


async def test_back_on_a_github_home_opened_earlier_still_asks_the_door(server: Build) -> None:
    here = await server()
    home = _shown(await here.run(GitHubCog, "home", _member(TEAM_ROLE)))

    pressed = await here.press(home, _button(home, "◀ Back"), _member(GUEST_ROLE))

    assert _told(pressed) == [OUTSIDE]
    pressed.edit_original_response.assert_not_awaited()


@pytest.mark.parametrize("own", [True, False], ids=["own-key", "another-persons-key"])
async def test_a_key_card_revokes_the_pressers_own_key_even_without_the_team_role(
    server: Build, own: bool
) -> None:
    here = await server()
    opened = await here.open(_member(TEAM_ROLE))
    async with here.sessions.begin() as session:
        token = await mint_agent_mcp_token(
            session,
            account_id=opened.state.account_id,
            tenant_id=here.tenant_id,
            agent_id=uuid.uuid4(),
            label="room-agent",
            secret=b"s" * 32,
            now=datetime.now(UTC),
            purpose="coding",
        )
    jti = token_jti(token)
    card = _McpAccessView(
        jti=jti, tenant_id=here.tenant_id, runtime=here.runtime, allowed_user_id=USER_ID
    )
    presser = _member(GUEST_ROLE)
    presser.id = USER_ID if own else USER_ID + 1

    pressed = await here.press(card, card.children[0], presser)

    async with here.sessions() as session:
        row = await get_mcp_token(session, jti=jti)
    assert row is not None and (row.revoked_at is not None) is own
    assert _told(pressed) == ([] if own else ["Only the command invoker can use these buttons."])


async def test_the_door_stays_shut_when_the_access_policy_cannot_be_read(server: Build) -> None:
    here = await server()
    opened = await here.open(_member(TEAM_ROLE))
    async with here.sessions.begin() as session:
        await save_unreadable_policy(session, tenant_id=here.tenant_id)
    here.provider_reads.clear()

    command = await here.run(AgentSetupCog, "agent_setup", _member(GUEST_ROLE))
    pressed = await here.press(opened, _button(opened, "🔍 Details"), _member(GUEST_ROLE))

    for refused in (command, pressed):
        [told] = _told(refused)
        assert told.splitlines()[0] == (
            "the access settings here can't be read, so Daimon can't reply; ask an admin to fix them"
        )
    command.edit_original_response.assert_not_awaited()
    pressed.edit_original_response.assert_not_awaited()
    assert here.provider_reads == []


async def test_here_is_open_to_an_outside_person_and_names_their_agent(server: Build) -> None:
    """The card sends them to /here, so it must work for them in that very room."""
    here = await server(room_agent_rule=True)

    shown = _text(_shown(await here.run(HereCog, "here", _member(GUEST_ROLE))))

    assert "space-agent" in shown and "room-agent" not in shown


# ---------------------------------------------------------------------------
# No control of the panel stands outside the door
# ---------------------------------------------------------------------------

DOOR = "ask_setup_door"
#: A screen or form of this folder that asks elsewhere, and where.
ASKS_ELSEWHERE: dict[type, str] = {
    GitHubHomeView: "`/github home` opens it for everyone; its Back button asks the door",
    _McpAccessView: "it only removes the presser's own access",
    NewRepoCard: "a notice only a server admin gets, whose own check admits only them",
}


_SCREENS = (discord.ui.View, discord.ui.LayoutView, discord.ui.Modal, discord.ui.DynamicItem)


def _modules() -> Iterator[ModuleType]:
    for found in pkgutil.iter_modules(agent_setup.__path__, f"{agent_setup.__name__}."):
        yield importlib.import_module(found.name)


def _screens() -> list[type]:
    return [
        value
        for module in _modules()
        for value in vars(module).values()
        if inspect.isclass(value)
        and value.__module__ == module.__name__
        and issubclass(value, _SCREENS)
        and value not in ASKS_ELSEWHERE
    ]


def _calls(source: str) -> list[ast.Call]:
    return [node for node in ast.walk(ast.parse(source)) if isinstance(node, ast.Call)]


def _name(call: ast.Call) -> str:
    return getattr(call.func, "id", None) or getattr(call.func, "attr", "")


def stands_behind_the_door(screen: type) -> bool:
    check = inspect.getsource(screen.interaction_check)  # pyright: ignore[reportAttributeAccessIssue, reportUnknownArgumentType, reportUnknownMemberType]
    asked = {_name(call) for call in _calls(textwrap.dedent(check))}
    asks = DOOR in asked or "interaction_check" in asked  # a form asks the page it stands on
    return asks and getattr(screen, "behind_door", True)


def test_every_screen_and_form_of_the_panel_asks_the_door_before_it_acts() -> None:
    screens = _screens()
    assert RosterView in screens and NewAgentModal in screens and len(screens) >= 18
    assert [screen.__name__ for screen in screens if not stands_behind_the_door(screen)] == []
    assert DOOR in inspect.getsource(GitHubHomeView._on_back)  # pyright: ignore[reportPrivateUsage]

    class NewForm(discord.ui.Modal, title="New"): ...

    assert not stands_behind_the_door(NewForm), "a plain form is what this test must catch"


def _made(screen: type, panel: RosterView) -> Any:
    """`screen` with only what its check reads, standing on `panel`."""
    made = screen.__new__(screen)
    if issubclass(screen, discord.ui.Modal):
        discord.ui.Modal.__init__(made, title="A form")  # a refused form is stopped
    made.allowed_user_id, made.state, made.runtime = USER_ID, panel.state, panel.runtime
    made.page = panel
    return made


@pytest.mark.parametrize("screen", _screens(), ids=lambda screen: screen.__name__)
async def test_a_guests_press_on_any_screen_or_form_tells_only_the_card(
    server: Build, screen: type
) -> None:
    """Each class's own check runs, on an instance with only what a check reads."""
    here = await server()
    made = _made(screen, await here.open(_member(TEAM_ROLE)))

    fresh, answered = (here.click(_member(GUEST_ROLE), answered=done) for done in (False, True))
    assert [await made.interaction_check(click) for click in (fresh, answered)] == [False, False]

    assert _told(fresh) == _told(answered) == [OUTSIDE]
    fresh.response.send_message.assert_awaited_once()
    answered.followup.send.assert_awaited_once()
    assert await made.interaction_check(here.click(_member(TEAM_ROLE))) is True


@pytest.mark.parametrize(
    "screen",
    [screen for screen in _screens() if not issubclass(screen, discord.ui.DynamicItem)],
    ids=lambda screen: screen.__name__,
)
async def test_a_press_on_any_screen_or_form_after_a_demotion_only_shows_the_roster(
    server: Build, screen: type
) -> None:
    here = await server()
    await here.make_daimon_admin()
    staff = _member(TEAM_ROLE)
    panel = await here.open(staff)
    assert [agent.name for agent in panel.state.roster_agents] == ["room-agent", "space-agent"]
    await here.make_daimon_admin(revoke=True)
    click = here.click(staff)

    assert await _made(screen, panel).interaction_check(click) is False

    assert _text(_shown(click)).splitlines() == ROOM_PANEL
    assert panel.state.is_admin is False and _told(click) == []


def test_every_control_of_the_panel_sits_on_a_screen_this_test_sees() -> None:
    """A callback, or a form another module owns, can only come from a screen checked above."""
    seen = {screen.__name__ for screen in _screens()} | {s.__name__ for s in ASKS_ELSEWHERE}
    seen |= {"PanelViewBase"}
    loose: list[str] = []
    for module in _modules():
        source = Path(str(module.__file__)).read_text()
        tree = ast.parse(source)
        for top in tree.body:
            owned = isinstance(top, ast.ClassDef) and top.name in seen
            for node in ast.walk(top):
                if isinstance(node, ast.Assign) and not owned:
                    loose += [
                        f"{module.__name__}:{node.lineno}"
                        for target in node.targets
                        if isinstance(target, ast.Attribute) and target.attr == "callback"
                    ]
                if isinstance(node, ast.Call) and _name(node) == "send_modal":
                    form = node.args[0]
                    if not (isinstance(form, ast.Call) and _name(form) in seen):
                        loose.append(f"{module.__name__}:{node.lineno}")
                if (
                    isinstance(node, ast.Call)
                    and _name(node) in ("search_button", "SearchModal")
                    and "check" not in {keyword.arg for keyword in node.keywords}
                ):
                    loose.append(f"{module.__name__}:{node.lineno}")
    assert loose == []
