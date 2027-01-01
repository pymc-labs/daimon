"""Tests for the task-continuity wiring in `DaimonBot._orchestrate`.

Covers what happens after `bind_session` returns or raises: the
`SessionPreparationFailed` / `SessionAgentMismatch` copy paths (no turn runs
either way), `is_setup` derived from `thread_binding_kind` rather than
`thread_binding_id`, `session_state` threaded into `render_turn_origin`, the
the absence of any system line beside the reply after a replacement, and the
post-answer "must finish" follow-up. `bind_session` and `run_prepared_turn` are patched at the names
`bot.py` imports (mirrors the existing `build_context_xml` patching
precedent in `test_orchestration.py`) so each test controls exactly the
`ContinuityOutcome` it wants to observe, without driving the full
session-preparation/compat pipeline (covered at the core level).
"""

from __future__ import annotations

import asyncio
import types
import uuid
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from functools import partial
from typing import Any, Literal
from unittest.mock import AsyncMock, MagicMock, patch

import anthropic as _anthropic
import discord
import httpx
import pytest
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.config import McpSettings, ThreadNamingSettings
from daimon.core.continuity.messages import (
    ACCESS_CHANGED_REASONS,
)
from daimon.core.discord_card import component_text
from daimon.core.ma_resolver import ResolverCache
from daimon.core.scope import DeploymentDefault, ResolvedConfig
from daimon.core.stores import tenant_ledger
from daimon.core.stores.turn_card_intents import list_recoverable_turn_card_intents
from daimon.core.turn.admission import Admission
from daimon.core.turn.deps import TurnDeps, build_turn_deps
from daimon.core.turn.errors import (
    SessionAgentMismatch,
    SessionBusyError,
    SessionPreparationFailed,
)
from daimon.core.turn.prepare import ContinuityOutcome, PreparedTurn
from daimon.core.turn.run import RunOutcome
from daimon.core.turn.state import TextBlock, TurnState
from daimon.core.turn_origin import render_turn_origin as real_render_turn_origin
from daimon.core.turn_origin import turn_origin as real_turn_origin
from daimon.testing.discord_builders import discord_runtime
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.settings_mock import mock_settings
from daimon.testing.turn_fakes import binds, holds_an_admins_turn
from mux.testing.drivers.anthropic.ma import build_stub_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import make_bot
from .shared_fakes import AsyncIter as _AsyncIter

# The answer replacing the card in place is the older mode.
pytestmark = pytest.mark.usefixtures("plain_cards")

_run_outcome = partial(RunOutcome, ma_session_id="sess_test", recovered=False)


_TENANT_UUID_NS = uuid.UUID("00000000-0000-0000-0000-0000000000aa")


async def _noop_recorder(*, event: object) -> None:
    return None


#: The text a driven turn "answers" with.
_ANSWER = "Here is the answer you asked for."


def _run_turn_revealing_answer(outcome: RunOutcome, *, answer: str = _ANSWER) -> object:
    """A `run_prepared_turn` stand-in that actually reveals an answer.

    The real driver ends a turn by calling `on_terminal_success`, which is
    where the answer text is delivered. A
    mock that only returns a `RunOutcome` never reaches that code, so these
    tests drive the lifecycle exactly as the driver would before returning.
    """

    async def _run(*_args: object, **kwargs: object) -> RunOutcome:
        lifecycle = kwargs["lifecycle"]
        await lifecycle.on_terminal_success(  # pyright: ignore[reportAttributeAccessIssue]
            TurnState(content=[TextBlock(kind="text", text=answer)])
        )
        return outcome

    return _run


def _card_words(card: discord.ui.LayoutView) -> str:
    return "\n".join(component_text(card.to_components()))


def _answer_without_footer(text: str) -> str:
    """The answer's text with the one `-#` footer line the turn adds below it removed."""
    body, _, footer = text.rpartition("\n")
    assert footer.startswith("-# "), f"the turn's footer line is last, got {footer!r}"
    return body


def _final_answer_text(message: MagicMock) -> str:
    """The content of the last message posted with answer text: the answer goes up under the card."""
    contents = [
        c.kwargs["content"] for c in message.channel.send.call_args_list if c.kwargs.get("content")
    ]
    assert contents, "the answer must have been posted"
    return str(contents[-1])


def _stub_resolved_config(
    *,
    thread_binding_id: uuid.UUID | None = None,
    thread_binding_kind: str | None = None,
) -> ResolvedConfig:
    return ResolvedConfig(
        agent_name="test-agent",
        agent_name_tier="tenant",
        environment_name="test-env",
        environment_name_tier="tenant",
        thread_binding_id=thread_binding_id,
        thread_binding_kind=thread_binding_kind,  # pyright: ignore[reportArgumentType]
    )


def _make_turn_deps(
    settings: MagicMock,
    anthropic: MagicMock,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    resolver_cache: ResolverCache,
    deployment_default: DeploymentDefault,
) -> TurnDeps:
    return build_turn_deps(
        settings,
        anthropic,
        sessionmaker,
        deployment_default=deployment_default,
        resolver_cache=resolver_cache,
        billing_config=None,
    )


def _make_runtime(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    anthropic: _anthropic.AsyncAnthropic | None = None,
) -> DiscordRuntime:
    settings = mock_settings()
    settings.agent_identity.enabled = True
    settings.mcp = McpSettings()
    settings.billing.markup = Decimal("1.0")
    settings.billing.signup_credit = Decimal("0")
    discord_settings = MagicMock()
    discord_settings.max_concurrent_turns_per_tenant = 100
    discord_settings.thread_open_notice_after_s = 3.0
    settings.discord = discord_settings
    settings.thread_naming = ThreadNamingSettings(enabled=False)
    if anthropic is None:
        anthropic = AsyncMock()
        anthropic.beta.agents.retrieve = AsyncMock(return_value=ma_agent())
        anthropic.beta.environments.retrieve = AsyncMock(return_value=ma_environment())
        anthropic.beta.agents.list = MagicMock(return_value=_AsyncIter([]))
    from daimon.core.ma_resolver import new_resolver_cache

    resolver_cache = new_resolver_cache()
    deployment_default = DeploymentDefault()
    return discord_runtime(
        settings=settings,
        anthropic=anthropic,
        sessionmaker=sessionmaker,
        deployment_default=deployment_default,
        resolver_cache=resolver_cache,
        turn_deps=_make_turn_deps(
            settings,
            anthropic,
            sessionmaker,
            resolver_cache=resolver_cache,
            deployment_default=deployment_default,
        ),
    )


def _make_thread_message(
    *,
    content: str = "<@999> hello",
    guild_id: int = 123456,
    thread_id: int = 5555,
    parent_id: int = 789,
    author_id: int = 111,
) -> MagicMock:
    message = MagicMock(spec=discord.Message)
    message.content = content
    message.author = MagicMock()
    message.author.bot = False
    message.author.id = author_id
    message.guild = MagicMock(spec=discord.Guild)
    message.guild.id = guild_id
    message.guild.owner_id = 1
    thread = MagicMock(spec=discord.Thread)
    thread.id = thread_id
    thread.parent_id = parent_id
    message_ref = MagicMock()
    message_ref.id = 42
    message_ref.edit = AsyncMock()
    thread.send = AsyncMock(return_value=message_ref)
    message.channel = thread
    message.add_reaction = AsyncMock()
    message.attachments = []
    message.mentions = [types.SimpleNamespace(id=999)]
    return message


def _make_prepared_turn(
    *, continuity: ContinuityOutcome, account_id: uuid.UUID, mapping_id: uuid.UUID
) -> PreparedTurn:
    from daimon.core.turn.admission import Admission

    admission = Admission(
        account_id=account_id,
        agent=ma_agent(),
        environment=ma_environment(),
        config=_stub_resolved_config(),
    )
    return PreparedTurn(
        admission=admission,
        ma_session_id="sess_test",
        mapping_id=mapping_id,
        watermark=None,
        reused=True,
        session_account_id=account_id,
        _record=_noop_recorder,
        continuity=continuity,
    )


async def _seed_tenant(db_session: AsyncSession, *, guild_id: str) -> uuid.UUID:
    tenant = await make_tenant(db_session, platform="discord", workspace_id=guild_id)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("100.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    await db_session.commit()
    return tenant.id


async def _assert_no_recoverable_cards(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with sessionmaker() as session:
        assert await list_recoverable_turn_card_intents(session, platform="discord") == []


@patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
async def test_session_preparation_failed_posts_copy_and_runs_no_turn(
    mock_resolve_config: AsyncMock,
    mock_resolve_env: AsyncMock,
    mock_resolve_agent: AsyncMock,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    guild_id = "700000001"
    tenant_id = await _seed_tenant(db_session, guild_id=guild_id)
    mock_resolve_config.return_value = _stub_resolved_config()
    mock_resolve_agent.return_value = "ag_test"
    mock_resolve_env.return_value = "env_test"

    runtime = _make_runtime(db_session_factory)
    bot = make_bot(runtime)
    message = _make_thread_message(guild_id=int(guild_id))

    with (
        patch(
            "daimon.adapters.discord.bot.bind_session",
            new_callable=AsyncMock,
            side_effect=SessionPreparationFailed(
                reasons=("agent_identity",),
                stage="checkpointed",
                retry_after=datetime.now(UTC),
            ),
        ),
        patch(
            "daimon.adapters.discord.bot.run_prepared_turn", new_callable=AsyncMock
        ) as mock_run_prepared_turn,
    ):
        await bot.on_message(message)

    mock_run_prepared_turn.assert_not_called()
    posted = [
        "\n".join(component_text(c.kwargs["view"].to_components()))
        for c in message.channel.send.return_value.edit.call_args_list
        if c.kwargs.get("view") is not None
    ]
    assert any("could not get test-agent ready" in p.lower() for p in posted), (
        f"expected the preparation-failed copy, got {posted}"
    )
    assert any(p is not None and "ask again to retry" in p.lower() for p in posted)
    await _assert_no_recoverable_cards(db_session_factory)
    _ = tenant_id


@pytest.mark.parametrize("selfhosted", [False, True])
@patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
async def test_responder_changed_without_handoff_posts_offer_and_runs_no_turn(
    mock_resolve_config: AsyncMock,
    mock_resolve_env: AsyncMock,
    mock_resolve_agent: AsyncMock,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    selfhosted: bool,
) -> None:
    guild_id = "700000002"
    tenant_id = await _seed_tenant(db_session, guild_id=guild_id)
    mock_resolve_config.return_value = _stub_resolved_config()
    mock_resolve_agent.return_value = "ag_test"
    mock_resolve_env.return_value = "env_test"

    runtime = _make_runtime(db_session_factory)
    # The owner-name lookup walks the tenant's live agents; give it one match
    # for the mismatch's `source_agent_id` so the copy names the real owner
    # rather than falling back to "the previous agent".
    runtime.anthropic.beta.agents.list = MagicMock(  # pyright: ignore[reportAttributeAccessIssue]
        return_value=_AsyncIter([ma_agent(id="ag_owner", name="owner-bot", tenant_id=tenant_id)])
    )
    bot = make_bot(runtime)
    message = _make_thread_message(guild_id=int(guild_id))

    from dataclasses import replace

    from daimon.adapters.discord.bot import admit as real_admit
    from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
    from mux.contracts.ids import ChannelRef

    async def admitted(*args: Any, **kwargs: Any) -> Any:
        original = await real_admit(*args, **kwargs)
        if not selfhosted:
            return original
        revision = ConfigRevision.create(
            ChannelRef(tenant_id=str(tenant_id), platform="discord", channel_id="1"),
            1,
            resolve_default(
                BackendConfig(backend="selfhosted", profile="selfhosted.loop", model="gpt-6-luna")
            ),
        )
        return replace(original, backend_revision=revision, backend_revision_origin="channel")

    with (
        patch("daimon.adapters.discord.bot.admit", side_effect=admitted),
        patch(
            "daimon.adapters.discord.bot.bind_session",
            new_callable=AsyncMock,
            side_effect=SessionAgentMismatch(
                mapping_id=uuid.uuid4(),
                session_id="sess_dead",
                source_agent_id="ag_owner",
                destination_agent_id="ag_test",
            ),
        ),
        patch(
            "daimon.adapters.discord.bot.run_prepared_turn", new_callable=AsyncMock
        ) as mock_run_prepared_turn,
    ):
        await bot.on_message(message)

    mock_run_prepared_turn.assert_not_called()
    views = [c.kwargs.get("view") for c in message.channel.send.return_value.edit.call_args_list]
    posted = [_card_words(view) for view in views if view is not None]
    assert any(
        "test-agent answers new conversations" in p and "owner-bot is still handling" in p
        for p in posted
    ), f"expected the responder-changed-without-handoff offer, got {posted}"
    assert any("**New thread**" in p for p in posted)
    assert all(view.to_components()[0].get("accent_color") is None for view in views if view)
    buttons = [
        item
        for view in views
        if view is not None
        for item in view.walk_children()
        if getattr(item, "custom_id", None)
    ]
    assert [getattr(b, "custom_id", None) for b in buttons] == ["tho:ag_test"], (
        "the notice carries the Hand over button for the agent the channel answers with"
    )
    await _assert_no_recoverable_cards(db_session_factory)


@patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
@patch("daimon.adapters.discord.bot.build_context_xml", new_callable=AsyncMock)
async def test_is_setup_false_for_a_handoff_binding(
    mock_build_context_xml: AsyncMock,
    mock_resolve_config: AsyncMock,
    mock_resolve_env: AsyncMock,
    mock_resolve_agent: AsyncMock,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    mock_build_context_xml.return_value = ("<user_query>hello</user_query>", [])
    guild_id = "700000003"
    tenant_id = await _seed_tenant(db_session, guild_id=guild_id)
    mock_resolve_config.return_value = _stub_resolved_config(
        thread_binding_id=uuid.uuid4(), thread_binding_kind="handoff"
    )
    mock_resolve_agent.return_value = "ag_test"
    mock_resolve_env.return_value = "env_test"

    agent = ma_agent(tenant_id=tenant_id)

    def _agents_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=agent.model_dump(mode="json"))

    runtime = _make_runtime(db_session_factory, anthropic=build_stub_anthropic(_agents_handler))
    bot = make_bot(runtime)
    message = _make_thread_message(guild_id=int(guild_id))
    account_id = uuid.uuid4()
    mapping_id = uuid.uuid4()
    prepared = _make_prepared_turn(
        continuity=ContinuityOutcome(), account_id=account_id, mapping_id=mapping_id
    )
    run_outcome = _run_outcome(state=TurnState(), mapping_id=mapping_id)

    with (
        patch(
            "daimon.adapters.discord.bot.bind_session",
            new_callable=AsyncMock,
            side_effect=binds(prepared),
        ),
        patch(
            "daimon.adapters.discord.bot.run_prepared_turn",
            new_callable=AsyncMock,
            return_value=run_outcome,
        ),
        patch("daimon.adapters.discord.bot.turn_origin", wraps=real_turn_origin) as spy,
    ):
        await bot.on_message(message)

    assert spy.call_args is not None
    assert spy.call_args.kwargs["is_setup"] is False, (
        "a handoff binding must not read as a setup conversation"
    )


@patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
@patch("daimon.adapters.discord.bot.build_context_xml", new_callable=AsyncMock)
@patch("daimon.adapters.discord.bot.build_delta_xml", new_callable=AsyncMock)
@pytest.mark.parametrize("reused", [True, False], ids=["continued", "new session"])
async def test_an_admins_turn_found_held_after_admission_says_so(
    mock_build_delta_xml: AsyncMock,
    mock_build_context_xml: AsyncMock,
    mock_resolve_config: AsyncMock,
    mock_resolve_env: AsyncMock,
    mock_resolve_agent: AsyncMock,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    reused: bool,
) -> None:
    """The message, its rebuild after a dead session and both cards go by what preparation
    decided: `is_admin` on the message decides what the agent may tell in this channel."""
    asked = [mock_build_delta_xml, mock_build_context_xml]
    for build in asked:
        build.return_value = ("<user_query>hello</user_query>", [])
    guild_id = "700000031"
    await _seed_tenant(db_session, guild_id=guild_id)
    mock_resolve_config.return_value = _stub_resolved_config()
    mock_resolve_agent.return_value = "ag_test"
    mock_resolve_env.return_value = "env_test"
    agent = ma_agent()

    def _agents_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=agent.model_dump(mode="json"))

    runtime = _make_runtime(db_session_factory, anthropic=build_stub_anthropic(_agents_handler))
    bot = make_bot(runtime)
    message = _make_thread_message(guild_id=int(guild_id))
    message.author = MagicMock(spec=discord.Member)
    message.author.bot, message.author.id, message.author.roles = False, 111, []
    message.guild.owner_id, message.author.guild = 111, message.guild
    cards: list[bool] = []
    controls: list[str] = []

    async def bind(_deps: Any, admission: Admission, **_kwargs: Any) -> PreparedTurn:
        prepared = _make_prepared_turn(
            continuity=ContinuityOutcome(), account_id=admission.account_id, mapping_id=uuid.uuid4()
        )
        watermark = "41" if reused else None
        return replace(prepared, admission=admission, reused=reused, watermark=watermark)

    async def run(*_args: Any, **kwargs: Any) -> RunOutcome:
        controls.append(kwargs["user_message"])
        controls.append(await kwargs["reseed_user_message"]())
        cards.append(kwargs["lifecycle"].requester_is_admin)
        cards.append(kwargs["recovery_lifecycle"](asyncio.Event()).requester_is_admin)
        return _run_outcome(state=TurnState(), mapping_id=None)

    with (
        patch("daimon.adapters.discord.bot.bind_session", holds_an_admins_turn(bind)),
        patch("daimon.adapters.discord.bot.run_prepared_turn", run),
    ):
        await bot.on_message(message)

    told = [call.kwargs["is_admin"] for build in asked for call in build.call_args_list]
    assert told == [False, False], "the message sent and its rebuild"
    assert len(controls) == 2
    assert all('"effective_role":"user"' in text.replace(" ", "") for text in controls)
    assert cards == [False, False]


@pytest.mark.parametrize(
    "transfer_kind",
    ["transcript", None],
    ids=["transcript_variant", "history_variant_default"],
)
@patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
@patch("daimon.adapters.discord.bot.build_context_xml", new_callable=AsyncMock)
async def test_outcome_replaced_after_loss_leaves_the_reply_as_the_agents_text(
    mock_build_context_xml: AsyncMock,
    mock_resolve_config: AsyncMock,
    mock_resolve_env: AsyncMock,
    mock_resolve_agent: AsyncMock,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    transfer_kind: Literal["transcript"] | None,
) -> None:
    """A dead-session recovery adds no system line of its own: what was lost is
    the agent's to say, so the reply is exactly the agent's text."""
    mock_build_context_xml.return_value = ("<user_query>hello</user_query>", [])
    guild_id = "700000006"
    await _seed_tenant(db_session, guild_id=guild_id)
    mock_resolve_config.return_value = _stub_resolved_config()
    mock_resolve_agent.return_value = "ag_test"
    mock_resolve_env.return_value = "env_test"

    runtime = _make_runtime(db_session_factory)
    bot = make_bot(runtime)
    message = _make_thread_message(guild_id=int(guild_id))
    account_id = uuid.uuid4()
    mapping_id = uuid.uuid4()
    prepared = _make_prepared_turn(
        continuity=ContinuityOutcome(), account_id=account_id, mapping_id=mapping_id
    )
    run_outcome = RunOutcome(
        state=TurnState(),
        ma_session_id="sess_recovered",
        mapping_id=mapping_id,
        recovered=True,
        continuity=ContinuityOutcome(state="replaced_after_loss", transfer_kind=transfer_kind),
    )

    with (
        patch(
            "daimon.adapters.discord.bot.bind_session",
            new_callable=AsyncMock,
            side_effect=binds(prepared),
        ),
        patch(
            "daimon.adapters.discord.bot.run_prepared_turn",
            new_callable=AsyncMock,
            side_effect=_run_turn_revealing_answer(run_outcome),
        ),
    ):
        await bot.on_message(message)

    assert _answer_without_footer(_final_answer_text(message)) == f"-# test-agent\n{_ANSWER}", (
        "the reply must be exactly the agent's text, with no system line"
    )
    sent_texts = [c.args[0] for c in message.channel.send.call_args_list if c.args]
    assert sent_texts == [], f"no system message may be sent about the loss, got {sent_texts}"


@patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
@patch("daimon.adapters.discord.bot.build_context_xml", new_callable=AsyncMock)
async def test_ordinary_turn_posts_no_system_message(
    mock_build_context_xml: AsyncMock,
    mock_resolve_config: AsyncMock,
    mock_resolve_env: AsyncMock,
    mock_resolve_agent: AsyncMock,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    mock_build_context_xml.return_value = ("<user_query>hello</user_query>", [])
    guild_id = "700000007"
    await _seed_tenant(db_session, guild_id=guild_id)
    mock_resolve_config.return_value = _stub_resolved_config()
    mock_resolve_agent.return_value = "ag_test"
    mock_resolve_env.return_value = "env_test"

    runtime = _make_runtime(db_session_factory)
    bot = make_bot(runtime)
    message = _make_thread_message(guild_id=int(guild_id))
    account_id = uuid.uuid4()
    mapping_id = uuid.uuid4()
    prepared = _make_prepared_turn(
        continuity=ContinuityOutcome(), account_id=account_id, mapping_id=mapping_id
    )
    run_outcome = _run_outcome(
        state=TurnState(), mapping_id=mapping_id, continuity=ContinuityOutcome()
    )

    with (
        patch(
            "daimon.adapters.discord.bot.bind_session",
            new_callable=AsyncMock,
            side_effect=binds(prepared),
        ),
        patch(
            "daimon.adapters.discord.bot.run_prepared_turn",
            new_callable=AsyncMock,
            return_value=run_outcome,
        ),
    ):
        await bot.on_message(message)

    sent_texts = [c.args[0] for c in message.channel.send.call_args_list if c.args]
    assert sent_texts == [], f"an ordinary turn posts no system message, got {sent_texts}"


@patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
@patch("daimon.adapters.discord.bot.build_context_xml", new_callable=AsyncMock)
async def test_pending_change_posts_must_finish_copy_after_the_answer(
    mock_build_context_xml: AsyncMock,
    mock_resolve_config: AsyncMock,
    mock_resolve_env: AsyncMock,
    mock_resolve_agent: AsyncMock,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    mock_build_context_xml.return_value = ("<user_query>hello</user_query>", [])
    guild_id = "700000005"
    await _seed_tenant(db_session, guild_id=guild_id)
    mock_resolve_config.return_value = _stub_resolved_config()
    mock_resolve_agent.return_value = "ag_test"
    mock_resolve_env.return_value = "env_test"

    runtime = _make_runtime(db_session_factory)
    bot = make_bot(runtime)
    message = _make_thread_message(guild_id=int(guild_id))
    account_id = uuid.uuid4()
    mapping_id = uuid.uuid4()
    prepared = _make_prepared_turn(
        continuity=ContinuityOutcome(pending=("model",)),
        account_id=account_id,
        mapping_id=mapping_id,
    )
    run_outcome = _run_outcome(state=TurnState(), mapping_id=mapping_id)

    with (
        patch(
            "daimon.adapters.discord.bot.bind_session",
            new_callable=AsyncMock,
            side_effect=binds(prepared),
        ),
        patch(
            "daimon.adapters.discord.bot.run_prepared_turn",
            new_callable=AsyncMock,
            return_value=run_outcome,
        ),
    ):
        await bot.on_message(message)

    cards = [c.kwargs["view"] for c in message.channel.send.call_args_list if "view" in c.kwargs]
    sent_texts = [_card_words(card) for card in cards]
    assert any(
        "still working on the previous message here" in t and "picks it up on the next message" in t
        for t in sent_texts
    ), f"expected the must-finish copy posted as a card after the answer, got {sent_texts}"


@patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
@patch("daimon.adapters.discord.bot.build_context_xml", new_callable=AsyncMock)
async def test_replaced_leaves_the_reply_as_the_agents_text_and_tells_the_agent(
    mock_build_context_xml: AsyncMock,
    mock_resolve_config: AsyncMock,
    mock_resolve_env: AsyncMock,
    mock_resolve_agent: AsyncMock,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A planned replacement adds nothing to the reply; the turn controls carry
    what did not come across so the agent says it."""
    mock_build_context_xml.return_value = ("<user_query>hello</user_query>", [])
    guild_id = "700000008"
    await _seed_tenant(db_session, guild_id=guild_id)
    mock_resolve_config.return_value = _stub_resolved_config()
    mock_resolve_agent.return_value = "ag_test"
    mock_resolve_env.return_value = "env_test"

    runtime = _make_runtime(db_session_factory)
    bot = make_bot(runtime)
    message = _make_thread_message(guild_id=int(guild_id))
    mapping_id = uuid.uuid4()
    prepared = _make_prepared_turn(
        continuity=ContinuityOutcome(state="replaced", transfer_kind="transcript"),
        account_id=uuid.uuid4(),
        mapping_id=mapping_id,
    )
    run_outcome = _run_outcome(
        state=TurnState(), mapping_id=mapping_id, continuity=prepared.continuity
    )

    with (
        patch(
            "daimon.adapters.discord.bot.bind_session",
            new_callable=AsyncMock,
            side_effect=binds(prepared),
        ),
        patch(
            "daimon.adapters.discord.bot.run_prepared_turn",
            new_callable=AsyncMock,
            side_effect=_run_turn_revealing_answer(run_outcome),
        ),
        patch(
            "daimon.adapters.discord.bot.render_turn_origin", wraps=real_render_turn_origin
        ) as spy,
    ):
        await bot.on_message(message)

    assert _answer_without_footer(_final_answer_text(message)) == f"-# test-agent\n{_ANSWER}", (
        "the reply must be exactly the agent's text, with no replacement summary"
    )
    sent_texts = [c.args[0] for c in message.channel.send.call_args_list if c.args]
    assert sent_texts == [], f"no summary may be sent as its own message, got {sent_texts}"
    state = spy.call_args.kwargs["session_state"]
    assert state is not None and state.lost == ("working files",), (
        "the turn controls must say what did not come across"
    )


@patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
@patch("daimon.adapters.discord.bot.build_context_xml", new_callable=AsyncMock)
async def test_replaced_with_no_answer_posts_no_summary_message(
    mock_build_context_xml: AsyncMock,
    mock_resolve_config: AsyncMock,
    mock_resolve_env: AsyncMock,
    mock_resolve_agent: AsyncMock,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A tool-only, cancelled or failed turn has no answer to hang a summary on,
    and none is posted on its own: the agent says what did not come across."""
    mock_build_context_xml.return_value = ("<user_query>hello</user_query>", [])
    guild_id = "700000009"
    await _seed_tenant(db_session, guild_id=guild_id)
    mock_resolve_config.return_value = _stub_resolved_config()
    mock_resolve_agent.return_value = "ag_test"
    mock_resolve_env.return_value = "env_test"

    runtime = _make_runtime(db_session_factory)
    bot = make_bot(runtime)
    message = _make_thread_message(guild_id=int(guild_id))
    mapping_id = uuid.uuid4()
    prepared = _make_prepared_turn(
        continuity=ContinuityOutcome(state="replaced", applied=("model",), transfer_kind="full"),
        account_id=uuid.uuid4(),
        mapping_id=mapping_id,
    )
    run_outcome = _run_outcome(
        state=TurnState(), mapping_id=mapping_id, continuity=prepared.continuity
    )

    with (
        patch(
            "daimon.adapters.discord.bot.bind_session",
            new_callable=AsyncMock,
            side_effect=binds(prepared),
        ),
        patch(
            "daimon.adapters.discord.bot.run_prepared_turn",
            new_callable=AsyncMock,
            return_value=run_outcome,
        ),
    ):
        await bot.on_message(message)

    sent_texts = [c.args[0] for c in message.channel.send.call_args_list if c.args]
    assert sent_texts == [], f"no summary may be posted on its own, got {sent_texts}"


@patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
async def test_session_busy_posts_must_finish_copy_and_runs_no_turn(
    mock_resolve_config: AsyncMock,
    mock_resolve_env: AsyncMock,
    mock_resolve_agent: AsyncMock,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A responder change that arrives while the previous turn is still running
    must not be made *around* that turn: the session still in flight belongs to
    the outgoing responder, so running this turn on it would answer as one agent
    inside another agent's workspace. No turn runs; the person is told the
    in-flight message finishes first."""
    guild_id = "700000010"
    await _seed_tenant(db_session, guild_id=guild_id)
    mock_resolve_config.return_value = _stub_resolved_config()
    mock_resolve_agent.return_value = "ag_test"
    mock_resolve_env.return_value = "env_test"

    runtime = _make_runtime(db_session_factory)
    bot = make_bot(runtime)
    message = _make_thread_message(guild_id=int(guild_id))

    with (
        patch(
            "daimon.adapters.discord.bot.bind_session",
            new_callable=AsyncMock,
            side_effect=SessionBusyError(
                pending_reasons=("agent_identity",), retry_after=datetime.now(UTC)
            ),
        ),
        patch(
            "daimon.adapters.discord.bot.run_prepared_turn", new_callable=AsyncMock
        ) as mock_run_prepared_turn,
    ):
        await bot.on_message(message)

    mock_run_prepared_turn.assert_not_called()
    edited = [
        "\n".join(component_text(c.kwargs["view"].to_components()))
        for c in message.channel.send.return_value.edit.call_args_list
        if c.kwargs.get("view") is not None
    ]
    assert (
        "test-agent takes over from your next message here.\n"
        "The message I'm working on now finishes with me."
    ) in edited, f"expected the busy copy edited into the status embed, got {edited}"
    await _assert_no_recoverable_cards(db_session_factory)


@pytest.mark.parametrize(
    ("reason", "said"),
    [
        *(
            (
                reason,
                "This channel's access settings changed while I was getting ready.\n"
                "Send your message again and I'll answer under the new settings.",
            )
            for reason in sorted(ACCESS_CHANGED_REASONS)
        ),
        (
            "session_active",
            "Daimon is still working in this conversation.\n"
            "Wait for it to finish, then @mention Daimon.",
        ),
    ],
)
@patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
async def test_session_busy_without_a_new_agent_names_no_takeover(
    mock_resolve_config: AsyncMock,
    mock_resolve_env: AsyncMock,
    mock_resolve_agent: AsyncMock,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    reason: str,
    said: str,
) -> None:
    """A seal landing while the turn is prepared, or a session running under another hold of
    the room, asks for a resend; another turn still running says to wait."""
    guild_id = "700000011"
    await _seed_tenant(db_session, guild_id=guild_id)
    mock_resolve_config.return_value = _stub_resolved_config()
    mock_resolve_agent.return_value = "ag_test"
    mock_resolve_env.return_value = "env_test"

    bot = make_bot(_make_runtime(db_session_factory))
    message = _make_thread_message(guild_id=int(guild_id))
    with (
        patch(
            "daimon.adapters.discord.bot.bind_session",
            new_callable=AsyncMock,
            side_effect=SessionBusyError(pending_reasons=(reason,), retry_after=datetime.now(UTC)),
        ),
        patch(
            "daimon.adapters.discord.bot.run_prepared_turn", new_callable=AsyncMock
        ) as mock_run_prepared_turn,
    ):
        await bot.on_message(message)

    mock_run_prepared_turn.assert_not_called()
    edited = [
        "\n".join(component_text(c.kwargs["view"].to_components()))
        for c in message.channel.send.return_value.edit.call_args_list
        if c.kwargs.get("view") is not None
    ]
    assert said in edited, edited
    await _assert_no_recoverable_cards(db_session_factory)


@patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
@patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
@patch("daimon.adapters.discord.bot.build_context_xml", new_callable=AsyncMock)
async def test_mention_turn_admin_settings_card_reads_no_agent_source(
    mock_build_context_xml: AsyncMock,
    mock_resolve_config: AsyncMock,
    mock_resolve_env: AsyncMock,
    mock_resolve_agent: AsyncMock,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A mention turn's admin settings cards (allowed providers, channel pin) read no
    agent source: a model switch has no card of its own, so nothing captures one."""
    from daimon.core import confirmation
    from daimon.core.config import TurnSettings

    mock_build_context_xml.return_value = ("<user_query>hello</user_query>", [])
    guild_id = "700000012"
    await _seed_tenant(db_session, guild_id=guild_id)
    mock_resolve_config.return_value = _stub_resolved_config()
    mock_resolve_agent.return_value = "ag_test"
    mock_resolve_env.return_value = "env_test"

    runtime = _make_runtime(db_session_factory)
    runtime.settings.turn = TurnSettings(channel_backends=True)
    bot = make_bot(runtime)
    message = _make_thread_message(guild_id=int(guild_id))
    account_id = uuid.uuid4()
    mapping_id = uuid.uuid4()
    prepared = _make_prepared_turn(
        continuity=ContinuityOutcome(), account_id=account_id, mapping_id=mapping_id
    )
    run_outcome = _run_outcome(
        state=TurnState(), mapping_id=mapping_id, continuity=ContinuityOutcome()
    )

    services: list[Any] = []
    real_callbacks = confirmation.backend_switch_callbacks

    def spy_callbacks(service: Any, **kwargs: Any) -> Any:
        services.append(service)
        return real_callbacks(service, **kwargs)

    monkeypatch.setattr(confirmation, "backend_switch_callbacks", spy_callbacks)
    capture_backend_source = AsyncMock()
    monkeypatch.setattr("daimon.core.turn.admission.capture_backend_source", capture_backend_source)

    with (
        patch(
            "daimon.adapters.discord.bot.bind_session",
            new_callable=AsyncMock,
            side_effect=binds(prepared),
        ),
        patch(
            "daimon.adapters.discord.bot.run_prepared_turn",
            new_callable=AsyncMock,
            return_value=run_outcome,
        ),
    ):
        await bot.on_message(message)

    (service,) = services
    assert service._capture_source is None, (  # pyright: ignore[reportPrivateUsage]
        "the admin cards read no agent source"
    )
    capture_backend_source.assert_not_awaited()
