"""Behavioural tests for the Details screen.

What matters here is honesty and reachability: the card must name the model a
reader recognises, say exactly what was recorded about the repo, list key names
without ever touching a value, carry the selected agent into setup, and refuse a
member's coding-tools click before any token exists.
"""

from __future__ import annotations

import datetime as dt
import uuid
from functools import partial
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import jwt as pyjwt
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.discord.agent_setup import details_view as details_view_mod
from daimon.adapters.discord.agent_setup import hydrate as hydrate_mod
from daimon.adapters.discord.agent_setup import mcp_access as mcp_access_mod
from daimon.adapters.discord.agent_setup.budget import (
    LAYOUT_COMPONENT_BUDGET,
    LAYOUT_TEXT_BUDGET,
)
from daimon.adapters.discord.agent_setup.details_view import (
    SHOW_FEWER_LABEL,
    SHOW_MORE_LABEL,
    DetailsView,
    build_details_container,
    picture_details_card,
)
from daimon.adapters.discord.agent_setup.mcp_access import CODING_TOOLS_REFUSAL
from daimon.adapters.discord.agent_setup.state import PanelState
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.agent_detail_lists import DETAIL_LIST_COLLAPSED_COUNT, DetailListName
from daimon.core.agent_details import (
    AgentDetails,
    KeyEntry,
    McpServerEntry,
    RepoBinding,
    SkillEntry,
    build_agent_details,
)
from daimon.core.discord_card import component_text
from daimon.core.github_repo_auth import RepoAccess
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.model_hosts import host_options, hosts_words
from daimon.core.model_switch import ModelPicker
from daimon.core.models_catalog import ModelChoice
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.roster import RosterAgent
from daimon.core.scope import AnsweringPlace, DeploymentDefault
from daimon.core.setup_conversations import setup_target_label, shared_keys_sentence
from daimon.core.stores.agent_avatars import AvatarRow
from daimon.core.stores.agent_owners import clear_owner, set_owner
from daimon.core.stores.domain import AccountRow, HostRule, McpTokenRow, ModelHost, TenantRow
from daimon.core.stores.mcp_tokens import count_tokens_for_account, get_mcp_token
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_helpers import walk as _walk
from daimon.testing.turn_fakes import deps_for
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, build_stub_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_details_container = partial(
    build_details_container, expanded_detail=None, is_admin=True, attribution=None
)


_PUBLIC_URL = "https://mcp.example.com"
_JWT_SECRET = "test-jwt-secret-32-bytes-padding!"
_FIXED_CHECK = dt.datetime(2026, 3, 4, tzinfo=dt.UTC)


def _roster_agent(name: str = "research-bot", *, ma_agent_id: str = "ag_research") -> RosterAgent:
    return RosterAgent(
        name=name, ma_agent_id=ma_agent_id, model_id="claude-sonnet-4-6", is_built_in=False
    )


def _details(
    *,
    name: str = "research-bot",
    purpose: str | None = "digs through the warehouse",
    answers_in: tuple[AnsweringPlace, ...] = (AnsweringPlace(tier="channel", channel_id="900"),),
    unrouted_note: str | None = None,
    repo: RepoBinding | None = None,
    keys: tuple[KeyEntry, ...] = (),
    skills: tuple[SkillEntry, ...] = (),
    skills_listing_truncated: bool = False,
    mcp_servers: tuple[McpServerEntry, ...] = (),
) -> AgentDetails:
    """A validated AgentDetails for tests that are about rendering, not derivation."""
    return AgentDetails(
        ma_agent_id="ag_research",
        name=name,
        purpose=purpose,
        model_id="claude-opus-4-8",
        model_display_name="Opus 4.8",
        daimon_managed=False,
        created_by_is_workspace=True,
        created_at=_FIXED_CHECK,
        answers_in=answers_in,
        answers_here=bool(answers_in),
        repo=repo,
        skills=skills,
        skills_listing_truncated=skills_listing_truncated,
        mcp_servers=mcp_servers,
        keys=keys,
        applies_note=f"Changes to {name} apply from the next message to it.",
        unrouted_note=unrouted_note,
    )


def _state(
    details: AgentDetails,
    *,
    account_id: uuid.UUID,
    is_admin: bool = True,
    expanded_detail: DetailListName | None = None,
    roster_page: int = 0,
    roster_size: int = 1,
) -> PanelState:
    agent = _roster_agent(details.name)
    others = tuple(
        _roster_agent(f"other-{index}", ma_agent_id=f"ag_other_{index}")
        for index in range(roster_size - 1)
    )
    return PanelState(
        roster=[],
        selected=None,
        account_id=account_id,
        is_admin=is_admin,
        guild_id=2001,
        channel_id=900,
        channel_name="growth",
        deployment_default=DeploymentDefault(),
        roster_agents=(agent, *others),
        answering=agent,
        selected_agent=agent,
        roster_page=roster_page,
        expanded_detail=expanded_detail,
        details=details,
    )


def _make_runtime(
    sessionmaker: Any = None, *, settings: Any = None, anthropic: AsyncAnthropic | None = None
) -> DiscordRuntime:
    if settings is None:
        settings = MagicMock()
        settings.agent_identity.enabled = True
    return DiscordRuntime(
        settings=settings,
        anthropic=anthropic if anthropic is not None else build_stub_anthropic(),
        sessionmaker=sessionmaker if sessionmaker is not None else MagicMock(),
        notebook_rate_limiter=RateLimiter(max_requests=999),
        billing_config=None,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        turn_deps=deps_for(),
    )


def _mcp_settings() -> MagicMock:
    settings = MagicMock()
    settings.agent_identity.enabled = True
    settings.mcp.public_url = _PUBLIC_URL
    secret = MagicMock()
    secret.get_secret_value.return_value = _JWT_SECRET
    settings.mcp.jwt_secret = secret
    return settings


def _admin_interaction(user_id: int = 42) -> MagicMock:
    interaction = MagicMock()
    interaction.user = MagicMock(spec=discord.Member)
    interaction.user.id = user_id
    interaction.user.guild_permissions.administrator = True
    interaction.guild.owner_id = user_id + 1
    interaction.guild_id = 2001
    interaction.response.is_done = MagicMock(return_value=False)
    interaction.response.defer = AsyncMock()
    interaction.response.send_message = AsyncMock()
    interaction.response.edit_message = AsyncMock()
    interaction.followup.send = AsyncMock()
    interaction.edit_original_response = AsyncMock()
    return interaction


def _member_interaction(user_id: int = 42) -> MagicMock:
    interaction = _admin_interaction(user_id)
    interaction.user.guild_permissions.administrator = False
    interaction.user.guild_permissions.manage_guild = False
    return interaction


def _container_text(container: discord.ui.Container[Any]) -> str:
    return "\n".join(
        str(item.content) for item in _walk(container) if isinstance(item, discord.ui.TextDisplay)
    )


def _find_button(view: discord.ui.LayoutView, label: str) -> discord.ui.Button[Any]:
    for item in _walk(view):
        if isinstance(item, discord.ui.Button) and item.label == label:
            return item
    raise AssertionError(f"No button labeled {label!r}")


def test_avatar_row_shows_public_image_and_admin_controls(account_id: uuid.UUID) -> None:
    details = _details()
    state = _state(details, account_id=account_id, is_admin=True)
    state.avatar_urls[details.name] = "https://mcp.example.com/avatars/token/abcdef123456.png"
    container = _details_container(state, details, identity_enabled=True)
    assert any(isinstance(item, discord.ui.Thumbnail) for item in _walk(container))
    assert "Shown next to this agent's messages." in _container_text(container)
    labels = {item.label for item in _walk(container) if isinstance(item, discord.ui.Button)}
    assert labels >= {"Use default", "Details"}
    assert "Change" not in labels
    assert not any(
        isinstance(item, discord.ui.Button) and item.custom_id == "agent-setup:avatar-change"
        for item in _walk(container)
    )

    member = _details_container(state, details, is_admin=False, identity_enabled=True)
    assert not any(
        isinstance(item, discord.ui.Button) and item.label in {"Change", "Use default", "Details"}
        for item in _walk(member)
    )
    built_in = _details_container(state, details, is_builtin=True, identity_enabled=True)
    assert "**Picture**" not in _container_text(built_in)

    disabled = _details_container(state, details, identity_enabled=False)
    assert "**Picture**" not in _container_text(disabled)
    assert not any(isinstance(item, discord.ui.Thumbnail) for item in _walk(disabled))
    assert not any(
        isinstance(item, discord.ui.Button) and item.label in {"Change", "Use default", "Details"}
        for item in _walk(disabled)
    )


@pytest.mark.parametrize("excluded", [False, True])
async def test_load_details_for_skips_avatar_with_identity_off_or_guild_excluded(
    monkeypatch: pytest.MonkeyPatch,
    excluded: bool,
) -> None:
    details = _details()
    state = _state(details, account_id=uuid.uuid4())
    session = AsyncMock()
    sessionmaker = MagicMock()
    sessionmaker.return_value.__aenter__ = AsyncMock(return_value=session)
    sessionmaker.return_value.__aexit__ = AsyncMock(return_value=None)
    settings = _mcp_settings()
    settings.agent_identity.enabled = excluded
    if excluded:
        settings.agent_identity.excluded_discord_guild_ids = ["2001"]
    runtime = _make_runtime(sessionmaker, settings=settings)
    monkeypatch.setattr(hydrate_mod, "load_agent_details", AsyncMock(return_value=details))
    avatar_lookup = AsyncMock()
    monkeypatch.setattr(hydrate_mod, "resolve_agent_identity", avatar_lookup)

    result = await hydrate_mod.load_details_for(
        runtime, state=state, agent=_roster_agent(details.name)
    )

    assert result is details
    assert state.avatar_urls[details.name] is None
    avatar_lookup.assert_not_awaited()


async def test_load_details_for_queues_picture_without_generating_in_panel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    details = _details()
    state = _state(details, account_id=uuid.uuid4())
    session = AsyncMock()
    sessionmaker = MagicMock()
    sessionmaker.return_value.__aenter__ = AsyncMock(return_value=session)
    sessionmaker.return_value.__aexit__ = AsyncMock(return_value=None)
    runtime = _make_runtime(sessionmaker, settings=_mcp_settings())
    monkeypatch.setattr(hydrate_mod, "load_agent_details", AsyncMock(return_value=details))
    lookup = AsyncMock(return_value=MagicMock(avatar_url=None))
    monkeypatch.setattr(hydrate_mod, "resolve_agent_identity", lookup)

    result = await hydrate_mod.load_details_for(
        runtime, state=state, agent=_roster_agent(details.name)
    )

    assert result is details
    assert lookup.await_args.kwargs["background_sessionmaker"] is sessionmaker


def test_managed_agent_details_hide_avatar_controls_even_if_roster_flag_is_false(
    account_id: uuid.UUID,
) -> None:
    details = _details().model_copy(update={"daimon_managed": True})
    state = _state(details, account_id=account_id, is_admin=True)
    view = DetailsView(state, runtime=_make_runtime(settings=_mcp_settings()), allowed_user_id=42)
    assert "**Picture**" not in _container_text(view.children[0])


async def test_reset_avatar_button_updates_detail_image(
    account_id: uuid.UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    from daimon.adapters.discord.agent_setup import details_view as details_module

    details = _details()
    state = _state(details, account_id=account_id)
    runtime = _make_runtime(settings=_mcp_settings())
    view = DetailsView(state, runtime=runtime, allowed_user_id=42)
    restored = AvatarRow(token="new-token", sha256="abcdef1234567890", png=b"", source="default")
    reset = AsyncMock(return_value=("Restored", restored))
    monkeypatch.setattr(details_module, "reset_agent_avatar", reset)
    view.swap_to = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
    interaction = _admin_interaction()

    reset_button = _find_button(view, "Use default")
    assert reset_button.custom_id == "agent-setup:avatar-reset"
    await reset_button.callback(interaction)
    reset.assert_not_awaited()
    confirmation = view.swap_to.await_args.args[1]  # pyright: ignore[reportUnknownMemberType]
    assert "Use the default picture?" in _container_text(confirmation.children[0])
    confirmation.swap_to = AsyncMock()
    await _find_button(confirmation, "Use default").callback(interaction)
    reset.assert_awaited_once()
    assert state.avatar_urls[details.name].endswith("/avatars/new-token/abcdef123456.png")  # type: ignore[union-attr]
    confirmation.swap_to.assert_awaited_once()


def test_picture_details_card_keeps_visibility_guidance() -> None:
    container = picture_details_card().to_component_dict()
    assert container.get("accent_color") is None, "a card draws no stripe"
    assert "**Visibility**\nAnyone who sees a message can open the picture." in "\n".join(
        component_text([container])
    )


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------


def test_details_shows_the_model_display_name_and_every_section_when_populated(
    account_id: uuid.UUID,
) -> None:
    details = _details(
        repo=RepoBinding(
            repo_url="acme/warehouse",
            default_branch="main",
            access=RepoAccess(kind="connected", credential="github_app", checked_at=_FIXED_CHECK),
        ),
        keys=(KeyEntry(name="SNOWFLAKE_TOKEN", updated_at=_FIXED_CHECK),),
        skills=(SkillEntry(type="custom", skill_id="sk_1", title="Warehouse SQL", version="3"),),
        mcp_servers=(McpServerEntry(name="linear", url="https://linear.example/mcp"),),
    )
    container = _details_container(
        _state(details, account_id=account_id), details, attribution="<@77>"
    )
    text = _container_text(container)

    assert "## research-bot" in text, "the plain header must name the agent"
    assert "digs through the warehouse" in text, "the purpose goes under the header"
    assert "**Model:** Opus 4.8" in text, "the model must show its display name, not its id"
    assert "<#900>" in text, "a channel it answers in renders as a channel mention"
    assert "[acme/warehouse](https://github.com/acme/warehouse)" in text, (
        "the working repo must be a link to the repo"
    )
    assert "`main`" in text, "the repo line must name the branch"
    assert "SNOWFLAKE_TOKEN" in text, "key names are shown"
    assert "Warehouse SQL" in text, "a resolved skill title is preferred over the skill id"
    assert "linear" in text, "an attached MCP server is listed by name"
    assert "Made by" not in text, "creator metadata is omitted from the compact card"
    assert text.index("**Model:**") < text.index("**Repository:**") < text.index("**Skills**"), (
        "the card reads model, then repository, then lists"
    )
    assert text.index("**Skills**") < text.index("**Connections**") < text.index("**Keys**"), (
        "lists render skills, connections, then keys"
    )
    assert "[linear](https://linear.example/mcp)" in text, "connection names link to their endpoint"


def test_details_shows_concrete_empty_states_when_nothing_is_attached(
    account_id: uuid.UUID,
) -> None:
    details = _details()
    container = _details_container(_state(details, account_id=account_id), details)
    text = _container_text(container)

    assert "**Repository:**" not in text, "an absent repo is omitted"
    assert "**Keys**" not in text, "an empty key list is omitted"
    assert "**Skills**" not in text, "an empty skill list is omitted"
    assert "**Connections**" not in text, "an empty connection list is omitted"
    assert "Made by" not in text, "no attribution line appears without a resolved creator"


@pytest.mark.parametrize("is_admin", [True, False])
def test_details_shows_the_unrouted_note_verbatim_in_the_readers_voice(
    account_id: uuid.UUID, is_admin: bool
) -> None:
    """A brand-new agent answers nowhere; core writes that sentence in the reader's voice."""
    details = build_agent_details(
        agent=ma_agent(id="ag_new", name="churn-explorer", description="looks at churn"),
        tenant_id=uuid.UUID(int=7),
        tenant=None,
        channels=[],
        default=DeploymentDefault(),
        resolved_here=None,
        repo=None,
        files=[],
        skill_titles={},
        skills_truncated=False,
        github=_github_facts(),
        public_mcp_url=None,
        is_admin=is_admin,
        channel_label="#growth",
    )
    assert details.unrouted_note is not None, "an agent routed nowhere must carry the note"

    container = _details_container(
        _state(details, account_id=account_id, is_admin=is_admin), details, is_admin=is_admin
    )
    text = _container_text(container)

    assert details.unrouted_note in text, "the note is rendered exactly as core wrote it"
    assert "Not answering in any channel yet." in text, "the fact comes first"
    expected_lead = "Tell Daimon" if is_admin else "An admin can tell Daimon"
    assert f"{expected_lead}: make churn-explorer answer in #growth." in text, (
        "the next step is in the reader's own voice"
    )
    assert "answers in" not in text, "an unrouted agent must not claim to answer anywhere"


def _github_facts() -> Any:
    from daimon.core.agent_details import GitHubDeploymentFacts

    return GitHubDeploymentFacts(app_configured=False)


@pytest.mark.parametrize(
    ("access", "expected"),
    [
        (
            RepoAccess(kind="connected", credential="github_app", checked_at=_FIXED_CHECK),
            "via GitHub App\n-# Last checked",
        ),
        (
            RepoAccess(kind="checked", credential="github_app", checked_at=_FIXED_CHECK),
            "via GitHub App\n-# Last checked",
        ),
        (RepoAccess(kind="not_checked", credential="none"), "not checked yet"),
        (
            RepoAccess(
                kind="needs_attention",
                credential="none",
                corrective="Add a token for acme/warehouse, or make it public.",
            ),
            "⚠️ needs attention — Add a token for acme/warehouse, or make it public.",
        ),
    ],
)
def test_repo_line_renders_the_recorded_access_state(
    account_id: uuid.UUID, access: RepoAccess, expected: str
) -> None:
    """Each RepoAccess kind gets its own sentence; none of them claims more than was recorded."""
    details = _details(
        repo=RepoBinding(repo_url="acme/warehouse", default_branch="main", access=access)
    )
    container = _details_container(_state(details, account_id=account_id), details)
    text = _container_text(container)

    assert expected in text, (
        f"RepoAccess {access.kind}/{access.credential} must render {expected!r}"
    )
    if access.kind != "connected":
        assert "connected" not in text, "only a working credential may read as connected"


def _details_with_list(name: DetailListName, count: int) -> AgentDetails:
    values = {
        "keys": {
            "keys": tuple(
                KeyEntry(name=f"KEY_{index:02d}", updated_at=_FIXED_CHECK) for index in range(count)
            )
        },
        "skills": {
            "skills": tuple(
                SkillEntry(
                    type="custom",
                    skill_id=f"skill-{index:02d}",
                    title=None,
                    version="1",
                )
                for index in range(count)
            )
        },
        "connections": {
            "mcp_servers": tuple(
                McpServerEntry(name=f"connection-{index:02d}", url=f"https://example.test/{index}")
                for index in range(count)
            )
        },
    }
    return _details(**values[name])  # pyright: ignore[reportArgumentType]  # test matrix selects one valid tuple field


@pytest.mark.parametrize("name", ["keys", "skills", "connections"])
@pytest.mark.parametrize("count", [0, 1, 5, 6, 7, 61])
def test_each_detail_list_collapses_and_expands_at_the_shared_limits(
    account_id: uuid.UUID, name: DetailListName, count: int
) -> None:
    details = _details_with_list(name, count)
    collapsed = _details_container(_state(details, account_id=account_id), details)
    collapsed_text = _container_text(collapsed)
    heading = {"keys": "Keys", "skills": "Skills", "connections": "Connections"}[name]
    assert (f"**{heading}**" in collapsed_text) is (count > 0), (
        "empty optional lists are omitted and populated lists retain their heading"
    )
    labels = [item.label for item in _walk(collapsed) if isinstance(item, discord.ui.Button)]
    assert (SHOW_MORE_LABEL in labels) is (count > DETAIL_LIST_COLLAPSED_COUNT), (
        "only a list with hidden rows offers expansion"
    )
    if count > DETAIL_LIST_COLLAPSED_COUNT:
        assert f"+{count - DETAIL_LIST_COLLAPSED_COUNT} more" in collapsed_text, (
            "the collapsed list reports every omitted row"
        )

        expanded = _details_container(
            _state(details, account_id=account_id, expanded_detail=name),
            details,
            expanded_detail=name,
        )
        expanded_text = _container_text(expanded)
        expanded_labels = [
            item.label for item in _walk(expanded) if isinstance(item, discord.ui.Button)
        ]
        assert SHOW_FEWER_LABEL in expanded_labels, "the expanded list can be collapsed"
        if count > 60:
            assert f"+{count - 60} more" in expanded_text, (
                "the expanded view reports rows beyond its hard cap"
            )


def test_details_renders_key_names_and_never_a_value(account_id: uuid.UUID) -> None:
    """The only thing a key can contribute to this card is its name."""
    keys = (
        KeyEntry(name="SNOWFLAKE_TOKEN", updated_at=_FIXED_CHECK),
        KeyEntry(name="STRIPE_KEY", updated_at=_FIXED_CHECK),
    )
    assert not hasattr(keys[0], "value"), "KeyEntry must never grow a value field"
    assert not hasattr(keys[0], "content"), "KeyEntry must never grow a content field"
    assert set(KeyEntry.model_fields) == {
        "name",
        "created_by_account_id",
        "last_set_by_account_id",
        "updated_at",
    }, "KeyEntry carries names and attribution only"

    details = _details(keys=keys)
    container = _details_container(_state(details, account_id=account_id), details)
    text = _container_text(container)
    for key in keys:
        assert key.name in text, f"{key.name} must be listed"
    assert shared_keys_sentence("research-bot") in text, (
        "the list must say who a stored key reaches"
    )


def test_truncated_skill_listing_says_so(account_id: uuid.UUID) -> None:
    details = _details(
        skills=(SkillEntry(type="custom", skill_id="sk_1", title=None, version="1"),),
        skills_listing_truncated=True,
    )
    container = _details_container(_state(details, account_id=account_id), details)
    text = _container_text(container)
    assert "sk_1" in text, "a skill with no resolved title falls back to its id"
    assert "-# Some skill names may be missing." in text, (
        "a truncated listing must admit it is incomplete"
    )


def test_empty_truncated_skill_listing_keeps_its_warning(account_id: uuid.UUID) -> None:
    details = _details(skills=(), skills_listing_truncated=True)
    container = _details_container(_state(details, account_id=account_id), details)

    text = _container_text(container)
    assert "**Skills**" not in text, "the empty optional list remains omitted"
    assert "-# Some skill names may be missing." in text, (
        "upstream truncation remains visible even when no accessible prefix was returned"
    )


def test_connection_link_escapes_name_and_url_markup(account_id: uuid.UUID) -> None:
    details = _details(
        mcp_servers=(McpServerEntry(name="search [private]", url="https://example.test/a_(b)"),)
    )
    container = _details_container(_state(details, account_id=account_id), details)

    assert "[search \\[private\\]](https://example.test/a_%28b%29)" in _container_text(container), (
        "connection links must not let names or URLs break Discord markdown"
    )


def test_many_routing_places_render_one_per_line_with_an_omission_count(
    account_id: uuid.UUID,
) -> None:
    details = _details(
        answers_in=tuple(
            AnsweringPlace(tier="channel", channel_id=str(10**17 + index)) for index in range(100)
        )
    )
    container = _details_container(_state(details, account_id=account_id), details)
    text = _container_text(container)

    assert "**Answers in:**\n<#100000000000000000>\n<#100000000000000001>" in text, (
        "multiple routing places use one complete place per line"
    )
    assert " more" in text, "bounded routing text reports how many complete places were omitted"


def test_long_fixed_fields_leave_room_for_lists_and_security_notes(
    account_id: uuid.UUID,
) -> None:
    details = _details(
        purpose="p" * 2000,
        repo=RepoBinding(
            repo_url=f"owner/{'r' * 300}",
            default_branch="b" * 300,
            access=RepoAccess(
                kind="needs_attention",
                credential="none",
                corrective="c" * 1000,
            ),
        ),
        keys=tuple(
            KeyEntry(name=f"KEY_{index:02d}_{'x' * 30}", updated_at=_FIXED_CHECK)
            for index in range(61)
        ),
    )
    view = DetailsView(
        _state(details, account_id=account_id, expanded_detail="keys"),
        runtime=_make_runtime(),
        allowed_user_id=42,
    )
    text = _container_text(
        next(item for item in view.children if isinstance(item, discord.ui.Container))
    )

    assert "…" in text, "overlong optional purpose text marks its truncation"
    assert "c" * 1000 in text, "the full corrective access text is preserved"
    assert shared_keys_sentence(details.name) in text, "the shared-key security note is preserved"
    assert view.content_length() <= LAYOUT_TEXT_BUDGET, "all visible text stays in Discord's budget"


async def test_expanding_a_detail_list_replaces_the_previous_expansion(
    account_id: uuid.UUID,
) -> None:
    details = _details_with_list("keys", 7).model_copy(
        update={
            "skills": _details_with_list("skills", 7).skills,
            "mcp_servers": _details_with_list("connections", 7).mcp_servers,
        }
    )
    state = _state(details, account_id=account_id, expanded_detail="keys")
    view = DetailsView(state, runtime=_make_runtime(), allowed_user_id=42)

    await view._on_toggle_detail(  # pyright: ignore[reportPrivateUsage]  # callback under test
        _admin_interaction(), name="skills"
    )

    assert state.expanded_detail == "skills", "opening Skills closes the previously-open Keys list"


def test_full_details_stays_within_the_component_budget(account_id: uuid.UUID) -> None:
    details = _details(
        repo=RepoBinding(
            repo_url="acme/warehouse",
            default_branch="main",
            access=RepoAccess(kind="connected", credential="github_app", checked_at=_FIXED_CHECK),
        ),
        keys=tuple(
            KeyEntry(name=f"KEY_{index:02d}_{'x' * 30}", updated_at=_FIXED_CHECK)
            for index in range(75)
        ),
        skills=tuple(
            SkillEntry(
                type="custom",
                skill_id=f"sk_{index}",
                title=f"Skill {index:02d} {'x' * 50}",
                version="1",
            )
            for index in range(75)
        ),
        mcp_servers=tuple(
            McpServerEntry(
                name=f"server-{index:02d}-{'x' * 30}",
                url=f"https://example.test/{index}/{'y' * 30}",
            )
            for index in range(75)
        ),
    )
    details = details.model_copy(update={"web_url": "https://web.example.test/agents/research-bot"})
    choices = tuple(
        ModelChoice(
            id=f"m{index}",
            label=f"Model {index}",
            description=None,
            is_default=False,
            provider="selfhosted",
        )
        for index in range(40)  # more than a select holds, so the search button shows
    )
    state = _state(details, account_id=account_id, expanded_detail="connections")
    state.avatar_urls[details.name] = "https://mcp.example.com/avatars/token/abcdef123456.png"
    state.model_picker = ModelPicker(
        choices=choices,
        current=choices[0].model,
        efforts=("low", "high"),
        hosts=host_options((ModelHost(slug="acme", name="Acme"),), None),
    )
    view = DetailsView(state, runtime=_make_runtime(), allowed_user_id=42)
    components = _walk(view)
    assert len(components) - 1 <= LAYOUT_COMPONENT_BUDGET, (
        f"the widest Details must fit inside {LAYOUT_COMPONENT_BUDGET} components; "
        f"counted {len(components) - 1}"
    )
    text_chars = sum(
        len(str(item.content)) for item in components if isinstance(item, discord.ui.TextDisplay)
    )
    assert text_chars <= LAYOUT_TEXT_BUDGET, (
        f"the widest Details must fit inside {LAYOUT_TEXT_BUDGET} display characters"
    )


# ---------------------------------------------------------------------------
# Navigation and actions
# ---------------------------------------------------------------------------


async def test_back_returns_to_the_roster_with_its_page_and_selection_intact(
    account_id: uuid.UUID,
) -> None:
    from daimon.adapters.discord.agent_setup.roster_view import RosterView

    details = _details()
    # Nine agents so page 1 exists; `paginate` clamps a page the roster cannot
    # fill, which would hide a Back that silently reset the page.
    state = _state(details, account_id=account_id, roster_page=1, roster_size=9)
    selected_before = state.selected_agent
    view = DetailsView(state, runtime=_make_runtime(), allowed_user_id=42)
    interaction = _admin_interaction()

    await _find_button(view, "◀ Back").callback(interaction)

    interaction.response.edit_message.assert_called_once()
    swapped = interaction.response.edit_message.call_args.kwargs["view"]
    assert isinstance(swapped, RosterView), "Back must return to the roster screen"
    assert swapped.state is state, "Back must reuse the panel's state, not refetch it"
    assert state.selected_agent is selected_before, "Back must not clear the selection"
    assert state.roster_page == 1, "Back must not reset the roster page"


async def test_setup_targets_the_agent_this_card_describes(account_id: uuid.UUID) -> None:

    captured: dict[str, Any] = {}

    async def _spy_open(_interaction: Any, **kwargs: Any) -> None:
        captured.update(kwargs)

    details = _details(name="churn-explorer")
    state = _state(details, account_id=account_id)
    view = DetailsView(state, runtime=_make_runtime(), allowed_user_id=42)
    interaction = _admin_interaction()

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(details_view_mod, "open_setup_conversation", _spy_open)
        await _find_button(view, setup_target_label("churn-explorer")).callback(interaction)

    assert captured["target"] is state.selected_agent, (
        "Manage must carry this card's agent as its target"
    )
    assert captured["target"] is not None and captured["target"].name == "churn-explorer"
    interaction.response.defer.assert_called_once()


async def test_rendered_details_actions_keep_the_card_agent_after_selection_changes(
    account_id: uuid.UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:

    setup_targets: list[RosterAgent | None] = []
    coding_targets: list[RosterAgent | None] = []

    async def _capture_setup(_interaction: Any, **kwargs: Any) -> None:
        setup_targets.append(kwargs["target"])

    async def _capture_coding_tools(
        _interaction: Any, *, agent: RosterAgent | None = None, **_kwargs: Any
    ) -> None:
        coding_targets.append(agent)

    monkeypatch.setattr(details_view_mod, "open_setup_conversation", _capture_setup)
    monkeypatch.setattr(details_view_mod, "send_coding_tools_access", _capture_coding_tools)
    details = _details(name="card-agent")
    state = _state(details, account_id=account_id)
    view = DetailsView(state, runtime=_make_runtime(), allowed_user_id=42)
    state.select_agent(_roster_agent("later-selection", ma_agent_id="ag_later"))

    await _find_button(view, setup_target_label("card-agent")).callback(_admin_interaction())
    await _find_button(view, "🧰 Use from your coding tools").callback(_admin_interaction())

    assert [agent.name if agent else None for agent in setup_targets] == ["card-agent"], (
        "the setup target stays bound to the Details card"
    )
    assert [agent.name if agent else None for agent in coding_targets] == ["card-agent"], (
        "coding-tool access stays bound to the Details card"
    )


@pytest.mark.parametrize("snapshot_is_admin", [True], ids=["demoted-admin"])
async def test_coding_tools_refuses_a_live_member_with_the_explanatory_refusal(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
    snapshot_is_admin: bool,
) -> None:
    """The view's is_admin is a snapshot; the click decides on the live member and mints nothing.

    Members don't see the button (see below); an admin demoted after the panel opened
    still can press it, so its refusal has to explain itself.
    """
    await _seed_tenant_and_account(
        db_session, tenant_id=tenant_id, account_id=account_id, external_id="guild-details-member"
    )
    router = MARouter()
    router.add_agent(ma_agent(id="ag_research", name="churn-explorer", tenant_id=tenant_id))
    monkeypatch.setattr(
        mcp_access_mod, "resolve_tenant_for_panel", AsyncMock(return_value=tenant_id)
    )
    details = _details(name="churn-explorer")
    state = _state(details, account_id=account_id, is_admin=snapshot_is_admin)
    runtime = _make_runtime(
        db_session_factory,
        settings=_mcp_settings(),
        anthropic=build_fake_anthropic(router.dispatch),
    )
    view = DetailsView(state, runtime=runtime, allowed_user_id=42)
    interaction = _member_interaction()

    button = _find_button(view, "🧰 Use from your coding tools")
    assert button.disabled is False
    await button.callback(interaction)

    kwargs = interaction.response.send_message.call_args.kwargs
    message = "\n".join(
        component_text(interaction.response.send_message.call_args.kwargs["view"].to_components())
    )
    assert message == CODING_TOOLS_REFUSAL, "a member gets the refusal naming the way round it"
    assert message == (
        "Only an admin or this agent's owner can make a coding key.\n\n"
        'Ask one of them to open this agent\'s Details and press "Use from your coding tools".'
    ), "two lines, a blank line apart"
    assert kwargs.get("ephemeral") is True, "the refusal is ephemeral"
    assert await count_tokens_for_account(db_session, account_id=account_id) == 0, (
        "a refused caller must reach no token material"
    )


async def test_coding_tools_mints_for_a_live_admin_in_a_separate_ephemeral(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
) -> None:
    """An admin's click mints a real token and delivers it on its own message.

    The panel's own ephemeral is untouched: the token block has to be plain
    copyable content, which a Components V2 card cannot carry.
    """
    await _seed_tenant_and_account(
        db_session, tenant_id=tenant_id, account_id=account_id, external_id="guild-details-mint"
    )
    agent = ma_agent(id="ag_research", name="research-bot", tenant_id=tenant_id)

    router = MARouter()
    router.add_agent(agent)
    monkeypatch.setattr(
        mcp_access_mod, "resolve_tenant_for_panel", AsyncMock(return_value=tenant_id)
    )

    details = _details()
    state = _state(details, account_id=account_id)
    runtime = _make_runtime(
        db_session_factory,
        settings=_mcp_settings(),
        anthropic=build_fake_anthropic(router.dispatch),
    )
    view = DetailsView(state, runtime=runtime, allowed_user_id=42)
    interaction = _admin_interaction()

    await _find_button(view, "🧰 Use from your coding tools").callback(interaction)

    interaction.response.send_message.assert_called_once()
    kwargs = interaction.response.send_message.call_args.kwargs
    assert kwargs["ephemeral"] is True, "token material is ephemeral"
    content: str = kwargs["content"]
    assert _PUBLIC_URL in content, "the config block must carry the deployment's MCP url"
    assert "claude mcp add" in content, "the one-liner must be offered first"
    interaction.response.edit_message.assert_not_called()
    interaction.edit_original_response.assert_not_called()

    token = content[content.index("Bearer ") + len("Bearer ") :].split('"')[0].strip()
    claims = pyjwt.decode(token, _JWT_SECRET.encode(), algorithms=["HS256"])
    row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
    assert row is not None, "an admin's click must write a real mcp_tokens row"
    assert row.account_id == account_id, "the token is attributed to the clicker's own account"


async def _seed_tenant_and_account(
    db_session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID, external_id: str
) -> tuple[TenantRow, AccountRow]:
    tenant = await make_tenant(
        db_session, platform="discord", workspace_id=external_id, id=tenant_id
    )
    account = await make_account(db_session, tenant=tenant, id=account_id)
    return tenant, account


async def test_a_member_sees_no_buttons_that_only_refuse(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
) -> None:
    """Coding tools and Add skill are admin changes, so a member's Details offers neither."""
    await _seed_tenant_and_account(
        db_session, tenant_id=tenant_id, account_id=account_id, external_id="guild-details-member2"
    )
    details = _details(name="churn-explorer")
    state = _state(details, account_id=account_id, is_admin=False)
    view = DetailsView(state, runtime=_make_runtime(db_session_factory), allowed_user_id=42)
    labels = {child.label for child in view.walk_children() if isinstance(child, discord.ui.Button)}
    assert "🧰 Use from your coding tools" not in labels
    assert "➕ Add skill" not in labels


# ---- owners: coding keys for the agent they own ----

_AGENT_MA_ID = "ag_research"


async def _owner_world(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    *,
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
    external_id: str,
    owns: str | None = _AGENT_MA_ID,
) -> MagicMock:
    """A tenant whose clicker owns agent `owns`; returns the fake MA runtime's anthropic."""
    await _seed_tenant_and_account(
        db_session, tenant_id=tenant_id, account_id=account_id, external_id=external_id
    )
    if owns is not None:
        await set_owner(
            db_session,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=owns),
            owner_account_id=account_id,
            source="admin_assigned",
        )
    router = MARouter()
    router.add_agent(ma_agent(id=_AGENT_MA_ID, name="research-bot", tenant_id=tenant_id))
    monkeypatch.setattr(
        mcp_access_mod, "resolve_tenant_for_panel", AsyncMock(return_value=tenant_id)
    )
    return build_fake_anthropic(router.dispatch)  # type: ignore[return-value]


async def _click_coding_tools(
    db_session_factory: async_sessionmaker[AsyncSession],
    anthropic: Any,
    *,
    account_id: uuid.UUID,
    interaction: MagicMock,
) -> str | None:
    """Press the button on the Details card; the minted token, or None when refused."""
    details = _details()
    state = _state(details, account_id=account_id, is_admin=False)
    state.owned_agent_ids.add(_AGENT_MA_ID)  # the card shows the button; the click decides
    runtime = _make_runtime(db_session_factory, settings=_mcp_settings(), anthropic=anthropic)
    view = DetailsView(state, runtime=runtime, allowed_user_id=42)
    await _find_button(view, "🧰 Use from your coding tools").callback(interaction)
    sent = interaction.response.send_message.call_args
    content = sent.kwargs.get("content")
    if content is None:
        assert (
            "\n".join(component_text(sent.kwargs["view"].to_components())) == CODING_TOOLS_REFUSAL
        )
        return None
    return content[content.index("Bearer ") + len("Bearer ") :].split('"')[0].strip()


async def _row_of(db_session: AsyncSession, token: str) -> McpTokenRow:
    claims = pyjwt.decode(token, _JWT_SECRET.encode(), algorithms=["HS256"])
    row = await get_mcp_token(db_session, jti=uuid.UUID(claims["jti"]))
    assert row is not None
    return row


async def test_an_owner_mints_a_thirty_day_coding_key_that_acts_as_themselves(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
) -> None:
    anthropic = await _owner_world(
        db_session,
        monkeypatch,
        account_id=account_id,
        tenant_id=tenant_id,
        external_id="guild-owner-mint",
    )

    token = await _click_coding_tools(
        db_session_factory, anthropic, account_id=account_id, interaction=_member_interaction()
    )

    assert token is not None, "the agent's owner may mint for it, without Manage Server"
    row = await _row_of(db_session, token)
    assert row.account_id == account_id, "the key's subject is the owner who pressed the button"
    assert row.purpose == "coding"
    assert row.expires_at is not None
    assert row.expires_at - row.created_at == dt.timedelta(days=30), "owner keys last 30 days"
    assert row.agent_id == str(derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=_AGENT_MA_ID))


async def test_an_admins_coding_key_still_lasts_ninety_days(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
) -> None:
    anthropic = await _owner_world(
        db_session,
        monkeypatch,
        account_id=account_id,
        tenant_id=tenant_id,
        external_id="guild-admin-mint",
        owns=None,
    )

    token = await _click_coding_tools(
        db_session_factory, anthropic, account_id=account_id, interaction=_admin_interaction()
    )

    assert token is not None
    row = await _row_of(db_session, token)
    assert row.expires_at is not None and row.expires_at - row.created_at == dt.timedelta(days=90)


async def test_an_owner_of_another_agent_is_refused_and_mints_nothing(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
) -> None:
    anthropic = await _owner_world(
        db_session,
        monkeypatch,
        account_id=account_id,
        tenant_id=tenant_id,
        external_id="guild-other-owner",
        owns="ag_someone_elses",
    )

    token = await _click_coding_tools(
        db_session_factory, anthropic, account_id=account_id, interaction=_member_interaction()
    )

    assert token is None
    assert await count_tokens_for_account(db_session, account_id=account_id) == 0


async def test_the_card_offers_coding_tools_and_keys_to_the_agents_owner_only(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
) -> None:
    await _seed_tenant_and_account(
        db_session, tenant_id=tenant_id, account_id=account_id, external_id="guild-owner-card"
    )
    details = _details()

    def labels(*, owns: bool) -> set[str | None]:
        state = _state(details, account_id=account_id, is_admin=False)
        if owns:
            state.owned_agent_ids.add(_AGENT_MA_ID)
        view = DetailsView(state, runtime=_make_runtime(db_session_factory), allowed_user_id=42)
        return {c.label for c in view.walk_children() if isinstance(c, discord.ui.Button)}

    owner_labels, member_labels = labels(owns=True), labels(owns=False)
    assert {"🧰 Use from your coding tools", "🔑 Coding keys"} <= owner_labels
    assert not {"🧰 Use from your coding tools", "🔑 Coding keys"} & member_labels


async def test_the_details_load_records_whether_the_reader_owns_the_agent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
) -> None:
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="2001")  # the panel's guild
    await _seed_tenant_and_account(
        db_session, tenant_id=tenant_id, account_id=account_id, external_id="2001"
    )
    await set_owner(
        db_session,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=_AGENT_MA_ID),
        owner_account_id=account_id,
        source="admin_assigned",
    )
    state = _state(_details(), account_id=account_id, is_admin=False)
    state.guild_id = 2001
    runtime = _make_runtime(db_session_factory)

    async with db_session_factory() as session:
        await hydrate_mod._record_ownership(  # pyright: ignore[reportPrivateUsage]
            session, state=state, agent=_roster_agent()
        )
    assert _AGENT_MA_ID in state.owned_agent_ids

    await clear_owner(
        db_session,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=_AGENT_MA_ID),
    )
    async with db_session_factory() as session:
        await hydrate_mod._record_ownership(  # pyright: ignore[reportPrivateUsage]
            session, state=state, agent=_roster_agent()
        )
    assert _AGENT_MA_ID not in state.owned_agent_ids
    del runtime


def test_open_in_web_link_button_follows_the_details_web_url(account_id: uuid.UUID) -> None:
    url = "https://app.example.com/w/x/agents/ag_research"
    linked = DetailsView(
        _state(_details().model_copy(update={"web_url": url}), account_id=account_id),
        runtime=_make_runtime(),
        allowed_user_id=42,
    )
    button = _find_button(linked, "Open in web")
    assert button.url == url, "the button opens the agent's page"
    assert button.style == discord.ButtonStyle.link, "it is a link button"
    plain = DetailsView(
        _state(_details(), account_id=account_id), runtime=_make_runtime(), allowed_user_id=42
    )
    assert "Open in web" not in [
        item.label for item in _walk(plain) if isinstance(item, discord.ui.Button)
    ], "no web url, no button"


def _model_view(count: int, *, query: str = "", account_id: uuid.UUID) -> DetailsView:
    from daimon.core.model_switch import ModelPicker
    from daimon.core.models_catalog import ModelChoice

    choices = tuple(
        ModelChoice(
            id=f"m{i}", label=f"Model {i}", description=None, is_default=False, provider="openai"
        )
        for i in range(count)
    )
    state = _state(_details(), account_id=account_id)
    state.model_picker = ModelPicker(choices=choices, current=choices[0].model)
    state.model_query = query
    return DetailsView(state, runtime=_make_runtime(settings=_mcp_settings()), allowed_user_id=42)


def test_the_host_select_names_who_may_run_it_and_the_current_choice(
    account_id: uuid.UUID,
) -> None:
    known = (ModelHost(slug="acme", name="Acme"), ModelHost(slug="zeta", name="Zeta"))

    def host_select(rule: HostRule | None) -> discord.ui.Select[Any]:
        state = _state(_details(), account_id=account_id)
        choices = (
            ModelChoice(
                id="m", label="Model", description=None, is_default=False, provider="selfhosted"
            ),
        )
        state.model_picker = ModelPicker(
            choices=choices,
            current=choices[0].model,
            hosts=host_options(known, rule),
            hosts_now=hosts_words(rule, known),
        )
        view = DetailsView(state, runtime=_make_runtime(), allowed_user_id=42)
        return next(
            i
            for i in _walk(view)
            if isinstance(i, discord.ui.Select) and str(i.placeholder).startswith("Who may run it")
        )

    assert [o.label for o in host_select(None).options if o.default] == ["Any host"]
    custom = host_select(HostRule(only=("acme", "zeta")))
    assert not any(o.default for o in custom.options), "no listed choice is the current one"
    assert custom.placeholder == "Who may run it: only Acme and Zeta"


def _model_options(view: DetailsView) -> list[str]:
    select = next(
        i for i in _walk(view) if isinstance(i, discord.ui.Select) and i.placeholder == "Model"
    )
    return [o.value for o in select.options]


def _has_search(view: DetailsView) -> bool:
    return any(isinstance(i, discord.ui.Button) and i.label == "Search models" for i in _walk(view))


async def test_the_model_select_offers_search_only_past_its_25_options(
    account_id: uuid.UUID,
) -> None:
    """A list that fits looks as before; a longer one lists the first 25 with a search."""
    assert not _has_search(_model_view(25, account_id=account_id))
    longer = _model_view(40, account_id=account_id)
    assert _has_search(longer)
    assert len(_model_options(longer)) == 25, "the first 25 show"


async def test_a_search_lists_the_matches_of_the_whole_offer_and_says_when_none(
    account_id: uuid.UUID,
) -> None:
    """A search finds a model past the first 25; a miss says so, and the search stays."""
    view = _model_view(40, account_id=account_id)
    view.swap_to = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
    await view._on_model_search(_admin_interaction(), "model 3")  # pyright: ignore[reportPrivateUsage]
    found = view.swap_to.await_args.args[1]  # pyright: ignore[reportUnknownMemberType]
    assert _model_options(found) == [f"openai:m{i}" for i in (3, *range(30, 40))]
    missed = _model_view(40, query="zzz", account_id=account_id)
    assert 'No model matches "zzz".' in _container_text(missed.children[0])
    assert _has_search(missed), "the search stays to try again"
