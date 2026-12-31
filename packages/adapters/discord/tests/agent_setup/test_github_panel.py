"""Discord GitHub panels keep links and repo changes private."""

from __future__ import annotations

import dataclasses
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.discord.agent_setup import github_new_repo as notice_module
from daimon.adapters.discord.agent_setup import github_repos as repos_module
from daimon.adapters.discord.agent_setup import github_requests as request_module
from daimon.adapters.discord.agent_setup.github_home import GitHubHomeView
from daimon.adapters.discord.agent_setup.github_repos import GitHubReposView
from daimon.adapters.discord.agent_setup.state import PanelState
from daimon.adapters.discord.commands.github import GitHubCog
from daimon.core.discord_card import component_text
from daimon.core.github_panel import GrantsPanel, RepoChoice
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.roster import RosterAgent
from daimon.core.stores import agent_owners
from daimon.core.stores.github_new_repo_notices import NewRepoNotice, NewRepoNoticeGroup
from daimon.core.stores.github_personal_links import digest, get_intent
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.testing.factories import make_tenant
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def test_discord_repo_read_rechecks_external_and_admin_actor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent = RosterAgent(name="helper", ma_agent_id="ag_helper", model_id="model", is_built_in=False)
    account_id = uuid.uuid4()
    state = PanelState(
        roster=[],
        selected=None,
        account_id=account_id,
        guild_id=123,
        channel_id=456,
        selected_agent=agent,
    )
    context = MagicMock()
    context.__aenter__ = AsyncMock(return_value=object())
    context.__aexit__ = AsyncMock(return_value=None)
    runtime = SimpleNamespace(
        anthropic=object(), sessionmaker=lambda: context, deployment_default=MagicMock()
    )
    view = GitHubReposView(state, runtime=runtime, allowed_user_id=7, agent=agent, panel=_panel())
    interaction = MagicMock()
    interaction.guild_id = 123
    interaction.response.defer = AsyncMock()
    interaction.user.id = 7
    monkeypatch.setattr(
        repos_module,
        "find_agent_by_derived_uuid",
        AsyncMock(
            return_value=SimpleNamespace(
                id="ag_helper", name="helper", metadata={"managed": "true"}
            )
        ),
    )
    monkeypatch.setattr(repos_module, "is_platform_admin", MagicMock(return_value=True))
    monkeypatch.setattr(
        repos_module,
        "get_account",
        AsyncMock(return_value=SimpleNamespace(id=account_id, tenant_id=view._ids()[0])),
    )
    assert await view.allowed(interaction), "a live server admin may manage the agent"


@pytest.mark.asyncio
async def test_new_repo_notice_defers_before_database_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    interaction = MagicMock()
    interaction.data = {"custom_id": f"github_notice:{uuid.uuid4()}:2026-10-08:connect"}
    interaction.response.defer = AsyncMock()
    interaction.followup.send = AsyncMock()

    @asynccontextmanager
    async def sessionmaker():  # type: ignore[no-untyped-def]
        yield object()

    async def get_tenant(_session: object, _tenant_id: uuid.UUID) -> None:
        interaction.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)

    monkeypatch.setattr(notice_module, "get_tenant", get_tenant)
    monkeypatch.setattr(notice_module, "notices_for_day", AsyncMock(return_value=None))
    runtime = SimpleNamespace(sessionmaker=sessionmaker)
    assert await notice_module.handle_dm_notice(interaction, runtime)  # type: ignore[arg-type]
    interaction.followup.send.assert_awaited_once()
    sent = interaction.followup.send.await_args.kwargs
    assert sent["ephemeral"] is True
    assert "\n".join(component_text(sent["view"].to_components())) == "This card is unavailable."


@pytest.mark.asyncio
async def test_discord_github_card_ids_reach_registered_listener(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    notice_handler = AsyncMock(return_value=False)
    request_handler = AsyncMock(return_value=True)
    monkeypatch.setattr(notice_module, "handle_dm_notice", notice_handler)
    monkeypatch.setattr(request_module, "handle_request_card", request_handler)
    runtime = object()
    interaction = MagicMock()
    interaction.client.runtime = runtime
    interaction.data = {"custom_id": f"github_request:{uuid.uuid4()}:approve"}
    await GitHubCog.on_interaction(object(), interaction)
    notice_handler.assert_awaited_once_with(interaction, runtime)
    request_handler.assert_awaited_once_with(interaction, runtime)

    notice_handler.reset_mock()
    notice_handler.return_value = True
    request_handler.reset_mock()
    interaction.data = {"custom_id": f"github_notice:{uuid.uuid4()}:2026-10-08:connect"}
    await GitHubCog.on_interaction(object(), interaction)
    notice_handler.assert_awaited_once_with(interaction, runtime)
    request_handler.assert_not_awaited()


def _embed_text(view: discord.ui.LayoutView) -> str:
    """A GitHub screen's words; it is a card, so they are in its components."""
    return "\n".join(component_text(view.to_components()))


def _panel() -> GrantsPanel:
    return GrantsPanel(
        working_repo="example/work",
        repos=(
            RepoChoice(
                repo_id=1,
                full_name="example/work",
                max_access="write",
                baseline="write",
                ceiling="write",
                staged=True,
                working=True,
            ),
        ),
        has_pending=True,
    )


@pytest.mark.parametrize("offered", [False, True])
@pytest.mark.parametrize("admin", [False, True])
def test_github_home_keeps_app_and_personal_buttons_separate(offered: bool, admin: bool) -> None:
    state = _helper_state(is_admin=admin, github_link_offered=offered)
    view = GitHubHomeView(
        state,
        runtime=SimpleNamespace(),  # type: ignore[arg-type]
        allowed_user_id=7,
        agent_counts=(),
        platform_admin=admin,
    )
    labels = [
        item.label
        for component in view.walk_children()
        if isinstance(component, discord.ui.Button)
        for item in (component,)
    ]
    if offered:
        assert "Link GitHub" in labels
        assert ("Connect repos" in labels) is admin
        assert "Connect GitHub" not in labels
    else:
        assert labels == ["Connect GitHub", "◀ Back"]


@pytest.mark.parametrize("offered", [False, True])
@pytest.mark.parametrize("role", ["platform_admin", "setup_admin", "owner", "member"])
async def test_github_home_button_press_writes_only_its_link_kind(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    offered: bool,
    role: str,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="123")
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="7"
    )
    if role == "owner":
        await agent_owners.set_owner(
            db_session,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_helper"),
            owner_account_id=principal.account_id,
            source="admin_assigned",
        )
    await db_session.commit()
    key = SecretStr(Fernet.generate_key().decode())
    runtime = SimpleNamespace(
        sessionmaker=db_session_factory,
        settings=SimpleNamespace(
            github_app=SimpleNamespace(
                app_id="app",
                app_slug="app",
                private_key="key",
                client_id="client",
                client_secret="secret",
            ),
            mcp=SimpleNamespace(app_root_url="https://example.test"),
            web=None,
            crypto=SimpleNamespace(keys=(key,)),
        ),
    )
    platform_admin = role == "platform_admin"
    view = GitHubHomeView(
        _helper_state(
            account_id=principal.account_id,
            github_link_offered=offered,
            is_admin=role in {"platform_admin", "setup_admin"},
            owned_agent_ids={"ag_helper"} if role == "owner" else set(),
        ),
        runtime=runtime,  # type: ignore[arg-type]
        allowed_user_id=7,
        platform_admin=platform_admin,
    )
    buttons = {
        button.label: button
        for button in view.walk_children()
        if isinstance(button, discord.ui.Button)
    }
    expected = {"Link GitHub"} if offered else {"Connect GitHub"}
    if offered and platform_admin:
        expected.add("Connect repos")
    assert set(buttons) == expected | {"◀ Back"}
    for label in ("Link GitHub", "Connect repos", "Connect GitHub"):
        button = buttons.get(label)
        if button is None:
            continue
        interaction = MagicMock(spec=discord.Interaction)
        interaction.guild_id = 123
        interaction.guild = SimpleNamespace(owner_id=None, name="team")
        interaction.user = MagicMock(spec=discord.Member)
        interaction.user.id = 7
        interaction.user.display_name = "Person"
        interaction.user.guild_permissions.administrator = platform_admin
        interaction.user.guild_permissions.manage_guild = False
        interaction.response.send_message = AsyncMock()
        await button.callback(interaction)
        sent = str(interaction.response.send_message.await_args.kwargs["view"].to_components())
        async with db_session_factory() as session:
            personal = await session.scalar(
                text("SELECT count(*) FROM github_personal_link_intents")
            )
            workspace = await session.scalar(
                text("SELECT count(*) FROM github_connect_invitations")
            )
        if label == "Link GitHub":
            assert personal == 1 and workspace == 0
            assert "/oauth/github/link/" in sent
        elif platform_admin:
            assert personal == (1 if offered else 0) and workspace == 1
            assert "/oauth/github/connect/" in sent
        else:
            assert personal == 0 and workspace == 0
            assert "Ask a server admin" in sent


@pytest.mark.parametrize("linked_login", [None, "linked-person"])
async def test_personal_github_page_button_mints_for_its_viewer_after_switch_off(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    linked_login: str | None,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="123")
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="discord", external_id="7"
    )
    await db_session.commit()
    runtime = SimpleNamespace(
        sessionmaker=db_session_factory,
        settings=SimpleNamespace(mcp=SimpleNamespace(app_root_url="https://example.test")),
    )
    view = GitHubHomeView(
        _helper_state(account_id=principal.account_id, github_link_offered=True, is_admin=False),
        runtime=runtime,  # type: ignore[arg-type]
        allowed_user_id=7,
        linked_login=linked_login,
        platform_admin=False,
    )
    label = "Use another GitHub account" if linked_login else "Link GitHub"
    button = next(
        button
        for button in view.walk_children()
        if isinstance(button, discord.ui.Button) and button.label == label
    )
    interaction = MagicMock(spec=discord.Interaction)
    interaction.guild_id = 123
    interaction.user.id = 7
    interaction.response.send_message = AsyncMock()
    await button.callback(interaction)
    interaction.response.send_message.assert_awaited_once()
    sent = interaction.response.send_message.await_args.kwargs
    assert sent["ephemeral"] is True
    assert label in str(sent["view"].to_components())
    components = str(sent["view"].to_components())
    assert "/oauth/github/link/" in components
    token = components.split("/oauth/github/link/", 1)[1].split("'", 1)[0]
    async with db_session_factory() as session:
        intent = await get_intent(session, token_hash=digest(token))
    assert intent is not None and intent.account_id == principal.account_id


async def test_demoted_viewer_is_refused_at_workspace_connection_press() -> None:
    view = GitHubHomeView(
        _helper_state(github_link_offered=True, is_admin=True),
        runtime=SimpleNamespace(),  # type: ignore[arg-type]
        allowed_user_id=7,
        platform_admin=True,
    )
    interaction = MagicMock(spec=discord.Interaction)
    interaction.guild_id = 123
    interaction.guild = SimpleNamespace(owner_id=None)
    interaction.user = MagicMock(spec=discord.Member)
    interaction.user.id = 7
    interaction.user.guild_permissions.administrator = False
    interaction.user.guild_permissions.manage_guild = False
    interaction.response.send_message = AsyncMock()
    button = next(
        button
        for button in view.walk_children()
        if isinstance(button, discord.ui.Button) and button.label == "Connect repos"
    )
    await button.callback(interaction)
    interaction.response.send_message.assert_awaited_once()
    assert "Ask a server admin" in str(
        interaction.response.send_message.await_args.kwargs["view"].to_components()
    )


def _helper_state(**changes: object) -> PanelState:
    agent = RosterAgent(name="helper", ma_agent_id="ag_helper", model_id="model", is_built_in=False)
    values: dict[str, object] = {
        "roster": [],
        "selected": None,
        "account_id": uuid.uuid4(),
        "is_admin": True,
        "guild_id": 123,
        "channel_id": 456,
        "selected_agent": agent,
    }
    values.update(changes)
    return PanelState(**values)  # type: ignore[arg-type]


def _live_panel(*names: str, ceiling: str = "write") -> GrantsPanel:
    return GrantsPanel(
        working_repo=None,
        repos=tuple(
            RepoChoice(
                index,
                name,
                "write",
                ceiling,  # type: ignore[arg-type]
                ceiling,  # type: ignore[arg-type]
                False,
                False,
                live_baseline=ceiling,  # type: ignore[arg-type]
                live_ceiling=ceiling,  # type: ignore[arg-type]
            )
            for index, name in enumerate(names, start=1)
        ),
    )


def _labels(view: discord.ui.LayoutView) -> list[str]:
    return [
        item.label or "" for item in view.walk_children() if isinstance(item, discord.ui.Button)
    ]


def test_discord_github_panels_are_read_only() -> None:
    agent = RosterAgent(name="helper", ma_agent_id="ag_helper", model_id="model", is_built_in=False)
    home = GitHubHomeView(
        _helper_state(),
        runtime=MagicMock(),
        allowed_user_id=7,
        agent_counts=((agent, 2),),
        linked_login="example-user",
        platform_admin=True,
    )
    assert "helper: 2 repos" in _embed_text(home)
    assert _labels(home) == ["Connect GitHub", "◀ Back"]
    panel = dataclasses.replace(_live_panel("ana/thesis", "ben/scraper"), working_repo="ana/thesis")
    view = GitHubReposView(
        _helper_state(),
        runtime=MagicMock(),
        allowed_user_id=7,
        agent=agent,
        panel=panel,
        connect_url="https://example.invalid/oauth/github/connect/token",
    )
    text = _embed_text(view)
    assert "ana/thesis\nben/scraper" in text
    assert "Working repo: ana/thesis" in text
    assert (
        "Open Connect GitHub to add or remove repos and choose a working repo, or ask helper in chat."
        in text
    )
    assert " · " not in text
    assert _labels(view) == ["Connect GitHub", "◀ Back"]
    empty = GitHubReposView(
        _helper_state(),
        runtime=MagicMock(),
        allowed_user_id=7,
        agent=agent,
        panel=GrantsPanel(repos=(), working_repo=None),
    )
    assert "No working repo" in _embed_text(empty)
    for stale in ("_on_remove", "_on_confirm", "_on_deactivate", "_setter", "_on_activate"):
        assert not hasattr(view, stale)


@asynccontextmanager
async def _fake_begin():  # type: ignore[no-untyped-def]
    yield MagicMock()


@pytest.mark.asyncio
async def test_discord_new_repo_card_releases_failed_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    notice = NewRepoNotice(
        tenant_id=uuid.uuid4(),
        installation_id=9,
        repo_full_name="example/new",
        queued_at=datetime.now(UTC),
        claimed_at=datetime.now(UTC),
    )
    claim = AsyncMock(return_value=NewRepoNoticeGroup(notices=(notice,)))
    finish = AsyncMock(return_value=True)
    monkeypatch.setattr(notice_module, "claim_notice_group", claim)
    monkeypatch.setattr(notice_module, "finish_notice", finish)
    monkeypatch.setattr(notice_module, "is_platform_admin", MagicMock(return_value=True))
    session = MagicMock()
    session.__aenter__ = AsyncMock(return_value=object())
    session.__aexit__ = AsyncMock(return_value=None)
    runtime = SimpleNamespace(
        sessionmaker=SimpleNamespace(begin=lambda: session),
        settings=SimpleNamespace(crypto=SimpleNamespace(keys=())),
    )
    interaction = MagicMock()
    interaction.user.id = 7
    interaction.followup.send = AsyncMock(
        side_effect=discord.HTTPException(MagicMock(status=500, reason="error"), "failed")
    )
    await notice_module.send_pending_notice(runtime, interaction, tenant_id=notice.tenant_id)
    assert finish.await_args.kwargs["delivered"] is False
    assert interaction.followup.send.await_args.kwargs["ephemeral"] is True


def test_discord_new_repo_card_hides_unverified_name() -> None:
    notice = NewRepoNotice(
        tenant_id=uuid.uuid4(),
        installation_id=9,
        repo_full_name="example/private",
        queued_at=datetime.now(UTC),
        claimed_at=datetime.now(UTC),
    )
    group = NewRepoNoticeGroup(notices=(notice,))
    generic = notice_module.NewRepoCard(MagicMock(), group, 7)
    assert [
        item.label for item in generic.walk_children() if isinstance(item, discord.ui.Button)
    ] == [
        "Connect more repos",
        "Back",
    ]
    named = notice_module.NewRepoCard(MagicMock(), group, 7, visible_names=("example/private",))
    assert [
        item.label for item in named.walk_children() if isinstance(item, discord.ui.Button)
    ] == [
        "Connect repo",
        "Not now",
        "Back",
    ]
