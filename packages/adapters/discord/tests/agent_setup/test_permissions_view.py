"""The Permissions screen: what it offers, who may click, and what a click stores."""

from __future__ import annotations

import uuid
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.agent_setup import permissions_view
from daimon.adapters.discord.agent_setup.permissions_view import (
    COPY_LABEL,
    RELEASE_LABEL,
    TEAM_CHANNEL_LABEL,
    TEAM_CHANNEL_OFF_LABEL,
    PermissionsView,
    build_permissions_view,
)
from daimon.adapters.discord.agent_setup.state import PanelState
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.access_policy import OPEN_RULE, AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.agent_lifecycle import AgentDiscardFailedError
from daimon.core.channel_rules import ChannelRuleStatus
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.outsiders import OutsiderVisibility
from daimon.core.scope import ChannelScopeRef, DeploymentDefault
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.channel_changes import list_changes
from daimon.core.stores.scoped_config_read import get_scope
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.security_audit import list_events
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.policy_races import ASSISTANT, change_during_rename, stored_policy
from daimon.testing.turn_fakes import deps_for
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from packages.adapters.discord.tests import audience_fakes as fake

GUILD_ID = 2001
CHANNEL_ID = 900000000000000001


def _runtime(sessionmaker: object, state: FakeMAState | None = None) -> DiscordRuntime:
    settings = MagicMock()
    settings.mcp.public_url = None
    settings.github.oauth_scopes = ()
    settings.crypto.keys = ()
    return DiscordRuntime(
        settings=settings,
        anthropic=build_fake_anthropic(make_fake_ma_handler(state or FakeMAState())),
        sessionmaker=sessionmaker,  # type: ignore[arg-type]
        notebook_rate_limiter=RateLimiter(max_requests=999),
        billing_config=None,
        deployment_default=DeploymentDefault(agent_name="daimon"),
        resolver_cache=new_resolver_cache(),
        turn_deps=deps_for(),
    )


OWN = ChannelRule(readers="own", writers="own")


def _view(
    runtime: DiscordRuntime,
    account_id: uuid.UUID,
    *,
    rule: ChannelRule = OPEN_RULE,
    agents: tuple[str, ...] = (),
) -> PermissionsView:
    state = PanelState(
        roster=[],
        selected=None,
        account_id=account_id,
        is_admin=True,
        guild_id=GUILD_ID,
        channel_id=CHANNEL_ID,
        channel_name="Team Alpha",
    )
    status = ChannelRuleStatus(rule, agents)
    return PermissionsView(state, runtime=runtime, allowed_user_id=42, status=status)


def _interaction(*, admin: bool = True) -> MagicMock:
    interaction = MagicMock()
    interaction.user = MagicMock(spec=discord.Member)
    interaction.user.id = 42
    interaction.user.guild_permissions.administrator = admin
    interaction.user.guild_permissions.manage_guild = False
    interaction.guild.owner_id = 999
    interaction.channel_id = CHANNEL_ID  # the press comes from inside the channel
    interaction.channel = MagicMock(spec=discord.TextChannel)
    interaction.response.is_done = MagicMock(return_value=False)
    interaction.response.send_message = AsyncMock()
    interaction.response.defer = AsyncMock()
    interaction.response.edit_message = AsyncMock()
    return interaction


def _walk(item: Any) -> list[Any]:
    found = [item]
    for child in getattr(item, "children", []) or []:
        found.extend(_walk(child))
    return found


def _labels(view: discord.ui.LayoutView) -> set[str]:
    return {node.label for node in _walk(view) if isinstance(node, discord.ui.Button)}


def _button(view: discord.ui.LayoutView, label: str) -> Any:
    return next(n for n in _walk(view) if isinstance(n, discord.ui.Button) and n.label == label)


def _text(view: discord.ui.LayoutView) -> str:
    return "\n".join(
        str(node.content) for node in _walk(view) if isinstance(node, discord.ui.TextDisplay)
    )


def _selects(view: discord.ui.LayoutView) -> list[Any]:
    return [n for n in _walk(view) if isinstance(n, discord.ui.Select)]


async def _choose(view: discord.ui.LayoutView, index: int, value: str, click: MagicMock) -> None:
    select = _selects(view)[index]
    select._values = [value]  # pyright: ignore[reportPrivateUsage]  # a real dispatch sets this
    await select.callback(click)


def test_screen_offers_both_sides_a_copy_and_a_release(account_id: uuid.UUID) -> None:
    runtime = _runtime(MagicMock())
    open_view = _view(runtime, account_id)
    assert _labels(open_view) == {"◀ Back", "Admins", COPY_LABEL, "Done"}, (
        "an open channel can take a copy"
    )
    defaults = [next(o.value for o in s.options if o.default) for s in _selects(open_view)]
    assert defaults == ["any", "any"], "each select shows the current side"
    kept = _view(runtime, account_id, rule=OWN, agents=("alpha",))
    assert _labels(kept) == {"◀ Back", "Admins", "Done"}, (
        "own agents are released by changing readers"
    )
    assert (
        "Who can read it: Only its own agents\n\nWho can post: Only its own agents\n\n"
        "Agents kept here: alpha"
    ) in _text(kept)
    inside = _view(runtime, account_id, rule=ChannelRule(readers="inside"), agents=("alpha",))
    assert RELEASE_LABEL in _labels(inside), "agents still kept here can be released"


async def test_a_member_who_lost_manage_server_changes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(session, platform="discord", workspace_id=str(GUILD_ID))
        account = await make_account(session, tenant=tenant)
    view = _view(_runtime(db_session_factory), account.id)
    member = _interaction(admin=False)
    await _choose(view, 1, "none", member)
    member.response.send_message.assert_awaited_once()
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=tenant.id)
        (event,) = await list_events(session, tenant_id=tenant.id)
    assert policy == TenantAccessPolicy(), "nothing was changed"
    assert (event.tool_name, event.outcome, event.reason) == (
        "panel:channel_rule",
        "denied",
        "needs_admin",
    ), "the refusal is audited"


@pytest.mark.parametrize("removal_fails", [False, True], ids=["success", "copy-remains"])
async def test_own_readers_refuse_a_shared_agent_then_copy_it_and_release(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    removal_fails: bool,
) -> None:
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(session, platform="discord", workspace_id=str(GUILD_ID))
        account = await make_account(session, tenant=tenant)
        for channel in (str(CHANNEL_ID), "900000000000000002"):
            await set_fields(
                session,
                scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=channel),
                tenant_id=tenant.id,
                agent_name="shared",
                mode="agent",
            )
    state = FakeMAState()
    agent = ma_agent(id="agent_shared", name="shared", tenant_id=tenant.id)
    state.agents[agent.id] = agent.model_dump(mode="json")
    runtime = _runtime(db_session_factory, state)

    refused = _interaction()
    await _choose(_view(runtime, account.id), 0, "own", refused)
    screen = refused.response.edit_message.call_args.kwargs["view"]
    assert "also answers outside this channel" in _text(screen), "the refusal says why"
    assert "Nothing was changed" in _text(screen)

    failure = AgentDiscardFailedError("team-alpha")
    if removal_fails:
        monkeypatch.setattr(permissions_view, "set_channel_rule", AsyncMock(side_effect=failure))

    copied = _interaction()
    await _button(screen, COPY_LABEL).callback(copied)
    screen = copied.response.edit_message.call_args.kwargs["view"]
    if removal_fails:
        assert str(failure) in _text(screen)
        assert "Nothing was changed" not in _text(screen)
        return
    assert "Made team-alpha, a copy of shared, for this channel." in _text(screen)
    assert (
        "Own agents only: only this channel's agents read and post here.\n\n-# Made team-alpha"
        in _text(screen)
    )
    async with db_session_factory() as session:
        scope = await get_scope(
            session, scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=str(CHANNEL_ID))
        )
        policy = await load_access_policy(session, tenant_id=tenant.id)
    assert scope is not None and scope.agent_name == "team-alpha", "the copy answers here"
    assert policy.channel_rules == {str(CHANNEL_ID): OWN}

    inside = _interaction()
    await _choose(screen, 0, "inside", inside)
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=tenant.id)
    assert policy.channel_rules == {str(CHANNEL_ID): ChannelRule(readers="inside")}
    assert policy.agent_rules == {"team-alpha": AgentRule(runs_in=(str(CHANNEL_ID),))}, (
        "the copy keeps its rule"
    )

    screen = inside.response.edit_message.call_args.kwargs["view"]
    released = _interaction()
    await _button(screen, RELEASE_LABEL).callback(released)
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=tenant.id)
    assert policy.agent_rules == {}, "releasing drops the copy's rule"
    assert "can now work in other channels" in _text(
        released.response.edit_message.call_args.kwargs["view"]
    )


async def test_writers_none_closes_the_channel(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(session, platform="discord", workspace_id=str(GUILD_ID))
        account = await make_account(session, tenant=tenant)
        await seed_access_policy(
            session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(
                channel_rules={str(CHANNEL_ID): ChannelRule(readers="inside")}
            ),
        )
    click = _interaction()
    rule = ChannelRule(readers="inside")
    await _choose(_view(_runtime(db_session_factory), account.id, rule=rule), 1, "none", click)
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=tenant.id)
    assert policy.channel_rules == {str(CHANNEL_ID): ChannelRule(readers="inside", writers="none")}


def test_permissions_shows_outsider_warning_and_confidential_shortcut(
    account_id: uuid.UUID,
) -> None:
    base = _view(_runtime(MagicMock()), account_id)
    for rule in (OPEN_RULE, OWN):
        view = PermissionsView(
            base.state,
            runtime=base.runtime,
            allowed_user_id=42,
            status=ChannelRuleStatus(rule, ()),
            visibility=OutsiderVisibility(outsiders_can_view=True),
        )
        assert ("outside your organisation" in _text(view)) is (rule.readers != "own")
        assert ("Make confidential" in _labels(view)) is (rule.readers != "own")


async def test_confidential_click_rechecks_admin_and_writes_rule(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=str(GUILD_ID))
        account = await make_account(session, tenant=tenant)
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=str(CHANNEL_ID)),
            tenant_id=tenant.id,
            agent_name="alpha",
            mode="agent",
        )
    agents = FakeMAState()
    agent = ma_agent(id="agent_alpha", name="alpha", tenant_id=tenant.id)
    agents.agents[agent.id] = agent.model_dump(mode="json")
    view = _view(_runtime(db_session_factory, agents), account.id)
    await view._on_confidential(_interaction(admin=False))  # pyright: ignore[reportPrivateUsage]
    async with db_session_factory() as session:
        assert (await load_access_policy(session, tenant_id=tenant.id)).channel_rules == {}
    await view._on_confidential(_interaction(admin=True))  # pyright: ignore[reportPrivateUsage]
    async with db_session_factory() as session:
        rule = (await load_access_policy(session, tenant_id=tenant.id)).channel_rules[
            str(CHANNEL_ID)
        ]
    assert rule.readers == "own"


async def test_internal_role_picker_rechecks_admin_and_preserves_other_rules(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=str(GUILD_ID))
        account = await make_account(session, tenant=tenant)
        await seed_access_policy(
            session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(channel_rules={str(CHANNEL_ID): ChannelRule(writers="none")}),
        )
    view = _view(_runtime(db_session_factory), account.id)
    view.internal_roles_select._values = [discord.Object(id=222, type=discord.Role)]  # pyright: ignore[reportPrivateUsage]
    await view._on_internal_roles(_interaction(admin=False))  # pyright: ignore[reportPrivateUsage]
    async with db_session_factory() as session:
        assert (await load_access_policy(session, tenant_id=tenant.id)).internal_role_ids == ()
    await view._on_internal_roles(_interaction(admin=True))  # pyright: ignore[reportPrivateUsage]
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=tenant.id)
    assert policy.internal_role_ids == ("222",)
    assert policy.channel_rules[str(CHANNEL_ID)].writers == "none"


async def test_here_confidential_shortcut_rechecks_admin(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.adapters.discord.confidential import MakeConfidentialView

    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=str(GUILD_ID))
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=str(CHANNEL_ID)),
            tenant_id=tenant.id,
            agent_name="alpha",
            mode="agent",
        )
    agents = FakeMAState()
    agent = ma_agent(id="agent_alpha", name="alpha", tenant_id=tenant.id)
    agents.agents[agent.id] = agent.model_dump(mode="json")
    view = MakeConfidentialView(_runtime(db_session_factory, agents), tenant.id, str(CHANNEL_ID))
    member = _interaction(admin=False)
    await view.make_confidential.callback(member)
    member.response.send_message.assert_awaited_once()
    async with db_session_factory() as session:
        assert (await load_access_policy(session, tenant_id=tenant.id)).channel_rules == {}
    admin = _interaction(admin=True)
    admin.edit_original_response = AsyncMock()
    await view.make_confidential.callback(admin)
    async with db_session_factory() as session:
        assert (await load_access_policy(session, tenant_id=tenant.id)).channel_rules[
            str(CHANNEL_ID)
        ].readers == "own"
    edit = admin.edit_original_response.await_args.kwargs
    assert isinstance(edit["view"], discord.ui.LayoutView), "the /here card stays a card"
    assert edit["content"] is None and edit["embeds"] == []


async def test_team_role_picker_saves_internal_roles_only_and_follows_the_internal_set(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=str(GUILD_ID))
        account = await make_account(session, tenant=tenant)
        await seed_access_policy(
            session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(internal_role_ids=("222", "333")),
        )
    base = _view(_runtime(db_session_factory), account.id)
    assert not hasattr(base, "team_roles_select"), "no team choice before internal roles"
    view = PermissionsView(
        base.state,
        runtime=base.runtime,
        allowed_user_id=42,
        status=ChannelRuleStatus(OPEN_RULE, ()),
        internal_role_ids=("222", "333"),
    )

    async def saved() -> TenantAccessPolicy:
        async with db_session_factory() as session:
            return await load_access_policy(session, tenant_id=tenant.id)

    view.team_roles_select._values = [discord.Object(id=333, type=discord.Role)]  # pyright: ignore[reportPrivateUsage]
    await view._on_team_roles(_interaction(admin=False))  # pyright: ignore[reportPrivateUsage]
    assert (await saved()).team_role_ids == (), "only an admin may choose"
    await view._on_team_roles(_interaction(admin=True))  # pyright: ignore[reportPrivateUsage]
    assert (await saved()).team_role_ids == ("333",)

    view.team_roles_select._values = [discord.Object(id=999, type=discord.Role)]  # pyright: ignore[reportPrivateUsage]
    await view._on_team_roles(_interaction(admin=True))  # pyright: ignore[reportPrivateUsage]
    assert (await saved()).team_role_ids == ("333",), "a role that is not internal is refused"

    view.internal_roles_select._values = [discord.Object(id=222, type=discord.Role)]  # pyright: ignore[reportPrivateUsage]
    await view._on_internal_roles(_interaction(admin=True))  # pyright: ignore[reportPrivateUsage]
    policy = await saved()
    assert policy.internal_role_ids == ("222",) and policy.team_role_ids == ()


@pytest.mark.parametrize("control", ["internal roles", "team roles", "team channel off"])
async def test_a_change_on_this_screen_during_a_rename_is_refused_and_keeps_it(
    db_clean: None, db_committing_engine: AsyncEngine, control: str
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=str(GUILD_ID))
        account = await make_account(session, tenant=tenant)
        before = TenantAccessPolicy(
            internal_role_ids=("222", "333"), team_room_ids=(str(CHANNEL_ID),)
        )
        await seed_access_policy(session, tenant_id=tenant.id, policy=before)
    base = _view(_runtime(sessions), account.id)
    view = PermissionsView(
        base.state,
        runtime=base.runtime,
        allowed_user_id=42,
        status=ChannelRuleStatus(OPEN_RULE, ()),
        internal_role_ids=("222", "333"),
    )
    chosen = [discord.Object(id=222, type=discord.Role)]
    view.internal_roles_select._values = chosen  # pyright: ignore[reportPrivateUsage]
    view.team_roles_select._values = chosen  # pyright: ignore[reportPrivateUsage]
    press = {
        "internal roles": view._on_internal_roles,  # pyright: ignore[reportPrivateUsage]
        "team roles": view._on_team_roles,  # pyright: ignore[reportPrivateUsage]
        "team channel off": view._on_team_channel_off,  # pyright: ignore[reportPrivateUsage]
    }[control]
    click = _interaction()

    ended = await change_during_rename(sessions, tenant.id, lambda: press(click))

    assert ended is None, ended
    kept = before.model_copy(update={"agent_rules": ASSISTANT})
    assert await stored_policy(sessions, tenant.id) == (kept, 3)
    assert (
        "The access settings changed since you opened them. Open them again and make your "
        "change there. Nothing was changed."
    ) in _text(click.response.edit_message.await_args.kwargs["view"])


async def test_internal_role_picker_saves_no_automatic_rule_and_loses_none(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With the audience mode on, a narrow room keeps its computed rule through this save."""
    from datetime import UTC, datetime, timedelta

    from daimon.core.audience_facts import RoomFacts
    from daimon.core.permissions import effective_channel_rule
    from daimon.core.stores import access_policy as policy_store
    from daimon.core.stores.audience_facts import StoredRoom, publish_facts
    from sqlalchemy import text

    async def mode_on(*_: object, **__: object) -> str:
        return "on"

    monkeypatch.setattr(policy_store, "audience_mode", mode_on)
    narrow = "9000000000000001"
    now = datetime.now(UTC)
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=str(GUILD_ID))
        account = await make_account(session, tenant=tenant)
        await seed_access_policy(
            session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(channel_rules={str(CHANNEL_ID): ChannelRule(writers="none")}),
        )
        await publish_facts(
            session,
            tenant_id=tenant.id,
            rooms={narrow: StoredRoom(RoomFacts(contained=False, narrow=True))},
            now=now,
            fresh_until=now + timedelta(minutes=10),
        )
    view = _view(_runtime(db_session_factory), account.id)
    view.internal_roles_select._values = [discord.Object(id=222, type=discord.Role)]  # pyright: ignore[reportPrivateUsage]
    await view._on_internal_roles(_interaction(admin=True))  # pyright: ignore[reportPrivateUsage]
    async with db_session_factory() as session:
        stored = (
            await session.execute(
                text("SELECT policy FROM tenant_access_policies WHERE tenant_id = :t"),
                {"t": tenant.id},
            )
        ).scalar_one()
        policy = await policy_store.load_access_policy(session, tenant_id=tenant.id)
    assert "automatic" not in str(stored) and narrow not in stored["channel_rules"]
    assert stored["internal_role_ids"] == ["222"]
    assert effective_channel_rule(policy, narrow).readers == "inside", "none was lost"


@pytest.mark.parametrize(
    ("visibility", "can_be_team", "marked", "readers", "labels"),
    [
        (
            {"outsiders_can_view": True},
            True,
            False,
            "any",
            {"Make confidential", TEAM_CHANNEL_LABEL},
        ),
        ({"outsiders_can_view": True}, False, False, "any", {"Make confidential"}),
        ({"outsiders_can_view": True}, True, False, "own", set[str]()),
        (
            {"outsiders_can_view": False, "team_channel": True},
            True,
            True,
            "any",
            {TEAM_CHANNEL_OFF_LABEL},
        ),
        ({"outsiders_can_view": False}, True, False, "any", set[str]()),
        # The stored mark can always be undone, whatever the channel looks like now.
        ({"outsiders_can_view": False}, True, True, "any", {TEAM_CHANNEL_OFF_LABEL}),
        (
            {"outsiders_can_view": True},
            False,
            True,
            "any",
            {"Make confidential", TEAM_CHANNEL_OFF_LABEL},
        ),
        ({"outsiders_can_view": None}, True, True, "own", {TEAM_CHANNEL_OFF_LABEL}),
    ],
    ids=[
        "offered",
        "not a text room",
        "kept to its own agents",
        "marked",
        "no outsiders",
        "marked, the outside people left",
        "marked, renamed with client",
        "marked, nothing known",
    ],
)
def test_team_channel_buttons_follow_the_warning_and_the_room_kind(
    account_id: uuid.UUID,
    visibility: dict[str, Any],
    can_be_team: bool,
    marked: bool,
    readers: str,
    labels: set[str],
) -> None:
    base = _view(_runtime(MagicMock()), account_id)
    view = PermissionsView(
        base.state,
        runtime=base.runtime,
        allowed_user_id=42,
        status=ChannelRuleStatus(OWN if readers == "own" else OPEN_RULE, ()),
        visibility=OutsiderVisibility(**visibility),
        can_be_team_channel=can_be_team,
        team_room=marked,
    )
    team_and_confidential = {"Make confidential", TEAM_CHANNEL_LABEL, TEAM_CHANNEL_OFF_LABEL}
    assert _labels(view) & team_and_confidential == labels


def _guest_room(name: str) -> tuple[Any, MagicMock]:
    """A text channel an outsider can view in a server the panel's channel belongs to."""
    overwrites = fake.internal_only()
    overwrites[fake.target(discord.User, 30)] = discord.PermissionOverwrite(view_channel=True)
    room = fake.channel(CHANNEL_ID, name, overwrites)
    server = fake.guild(channels=[room])
    server.get_channel = MagicMock(return_value=room)
    return room, server


async def _team_room_setup(
    db_session_factory: async_sessionmaker[AsyncSession], name: str
) -> tuple[Any, PermissionsView, MagicMock]:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=str(GUILD_ID))
        account = await make_account(session, tenant=tenant)
        await seed_access_policy(
            session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(internal_role_ids=(str(fake.CORE), str(fake.FRIEND))),
        )
    _, server = _guest_room(name)
    press = _interaction()
    press.guild = server
    view = await build_permissions_view(
        press,
        runtime=_runtime(db_session_factory),
        state=_view(_runtime(db_session_factory), account.id).state,
        allowed_user_id=42,
    )
    return tenant, view, press


async def test_team_channel_press_marks_the_room_records_it_and_offers_the_way_back(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant, view, press = await _team_room_setup(db_session_factory, "guest")
    assert TEAM_CHANNEL_LABEL in _labels(view)

    refused = _interaction(admin=False)
    refused.guild = press.guild
    await _button(view, TEAM_CHANNEL_LABEL).callback(refused)
    async with db_session_factory() as session:
        assert (await load_access_policy(session, tenant_id=tenant.id)).team_room_ids == ()
        assert await list_changes(session, tenant_id=tenant.id, channel_id=str(CHANNEL_ID)) == []
        (event,) = await list_events(session, tenant_id=tenant.id)
    assert (event.outcome, event.reason) == ("denied", "needs_admin")

    await _button(view, TEAM_CHANNEL_LABEL).callback(press)
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=tenant.id)
        (change,) = await list_changes(session, tenant_id=tenant.id, channel_id=str(CHANNEL_ID))
    assert policy.team_room_ids == (str(CHANNEL_ID),)
    assert (change.setting, change.before, change.after, change.surface) == (
        "team_room",
        False,
        True,
        "panel",
    )
    card = press.response.edit_message.call_args.kwargs["view"]
    assert _labels(card) & {TEAM_CHANNEL_LABEL, TEAM_CHANNEL_OFF_LABEL} == {TEAM_CHANNEL_OFF_LABEL}
    assert "counts as your team here" in _text(card) or "count as your team" in _text(card)

    off = _interaction()
    off.guild = press.guild
    await _button(card, TEAM_CHANNEL_OFF_LABEL).callback(off)
    async with db_session_factory() as session:
        assert (await load_access_policy(session, tenant_id=tenant.id)).team_room_ids == ()


async def test_a_client_named_channel_is_not_offered_as_a_team_channel(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    _, view, _ = await _team_room_setup(db_session_factory, "client-acme")
    assert "Make confidential" in _labels(view)
    assert TEAM_CHANNEL_LABEL not in _labels(view)
